#!/usr/bin/env python3
"""Country-level aggregation of LSMS-ISA survey data.

This module defines the library's two core runtime classes:

- :class:`Country` — the primary user-facing interface. Exposes the
  country's waves, data scheme, and one method per table registered in
  ``{Country}/_/data_scheme.yml`` (plus derived tables dispatched via
  ``__getattr__`` using :data:`_ROSTER_DERIVED` / :data:`_FOOD_DERIVED`).
  Table methods aggregate across waves, consult the parquet cache under
  ``data_root()``, and return a DataFrame through :meth:`_finalize_result`
  — which applies kinship expansion, canonical spelling enforcement,
  dtype coercion, and the :meth:`_join_v_from_sample` cluster-index
  augmentation.

- :class:`Wave` — a view into a single wave of a single country. Used
  internally by :class:`Country` to drive wave-level extraction via
  :func:`~lsms_library.local_tools.df_data_grabber`.

The module also defines :class:`StageInfo`, a small dataclass describing
a single DVC stage entry discovered from the stage layer's ``dvc.yaml``
files (Uganda, Senegal, Malawi, Togo, Kazakhstan, Serbia, GhanaLSS).

Cache behavior is documented in ``CLAUDE.md`` — in brief, v0.7.0+ does a
best-effort cache read at the top of :func:`load_dataframe_with_dvc`
before consulting DVC; set ``LSMS_NO_CACHE=1`` to bypass it. The cache
stores pre-transformation data, and all harmonization happens at API
read time inside :meth:`Country._finalize_result`.
"""
from __future__ import annotations

import pandas as pd
import numpy as np
import yaml
from importlib.resources import files
import importlib
from collections import defaultdict
from .local_tools import df_data_grabber, format_id, get_categorical_mapping, get_dataframe, map_index, get_formatting_functions, panel_ids, id_walk, all_dfs_from_orgfile, to_parquet
from .local_tools import (CATEGORICAL_KEY_ATTR, CATEGORICAL_MAPPING_DIR,
                          CATEGORICAL_MAPPING_FILE,
                          CATEGORICAL_RESERVED_COLUMNS,
                          categorical_mapping_files,
                          load_categorical_level,
                          _capture_categorical_files,
                          _exec_declared_source_module)
from .local_tools import (
    LSMS_CACHE_SCHEMA,
    cached_file_hash,
    source_fingerprint,
    scan_script_data_refs,
    read_parquet_cache_hash,
    cache_freshness,
    stamp_parquet_hash,
    read_parquet_grain_audit,
    read_parquet_cache_waves,
    read_parquet_make_inputs,
    read_parquet_datetime_audit, read_parquet_missing_code_audit,
    read_parquet_build_drops,
    _read_parquet_with_index_policy,
    _read_managed_parquet_cache,
    _read_script_wave_parquet,
    _WAVE_STAMP_ENV, _WAVE_STAMP_SCOPE, _WAVE_STAMP_KEY,
    _read_open_country_parquet_cache,
    _NIGERIA_W5_DATE_COLUMNS_KEY,
    _CountryCacheFooter,
    _MALI_PREPARED_CROP_MONTHS_KEY,
    _ETHIOPIA_PREPARED_CROP_MONTHS_KEY,
    _BUILD_DROPS_KEY,
    _CACHE_HASH_KEY, _CACHE_WAVES_KEY,
    _WAVE_HANDOFF_PREFIX,
    _WAVE_RESULT,
    _WAVE_RESULT_PARENT,
    source_tier,
    _collect_file_paths_from_block,
)
from .paths import data_root, countries_root
from .yaml_utils import load_yaml
from .currency import CURRENCY_LEVEL, attach_currency, is_monetary_table
# Safe at module level: transformations imports only local_tools /
# build_transforms / cfe, never country -- so there is no cycle -- and
# lsms_library/__init__.py imports it anyway.  The other `transformations`
# imports in this file are function-local for historical reasons; this one is
# on the hot read path (_finalize_result), so it is hoisted.
from .transformations import UNIT_KG_ATTRS_KEY, validate_acquisition_source
from .build_transforms import build_context
from . import _build_turns
from .errors import (CountryInputGenerationError, CrosswalkFormatError,
                     DeclaredWaveConfigError,
                     LabelUnavailableError, LostWaveError, UnitsUnavailableError,
                     UnregisteredCountryError, WaveInputGenerationError)
from ._build_registry import (
    build_transform, build_transforms_fingerprint,
    explicit_build_dependency_fingerprint, framework_imports_fingerprint,
)
from .absent_columns import (absent_columns, check_against_scheme, listed_for,
                             report_arrivals, site_b_absent_columns)
from .null_read_audit import check_declared_columns
from . import crop_expenditures as _crop_expenditures
from . import datetime_parse as _datetime_parse
from . import _wave_column_schema
from .datetime_parse import (
    DatetimeCoercionWarning, DatetimeAmbiguityWarning, DatetimeParseWarning,  # noqa: F401  (re-exported)
    DatetimeParseError, DatetimeStringAtReadWarning, datetime_reports,       # noqa: F401
    _DATETIME_LEDGER, _YEAR_LAST_DATE, apply_datetime_specs, is_datetime_spec,
    internal_date_operand_fingerprint, internal_month_operand_fingerprint,
    replay_datetime_audit, spec_source_vars, wave_datetime_audit,
    _date_script_receipts, _strict_date_consumer, _date_strict,
    _interview_date_script_folders, _require_scoped_date_reports,
    _require_crop_month_reports,
)
from .null_index_audit import check_index_levels
# Site I's family, reused by _add_market_index for the `m` level it mints.
from .null_index_audit import (NullIndexKeyError, NullIndexKeyWarning,
                               _NULL_INDEX_LEDGER,
                               _read_strict as _null_index_strict)
from .quantity_audit import check_quantities
from .coping import normalise_coping
from .farm_participation import (attach_attrs as _farm_participation_attrs,
                                 report_not_served as _farm_participation_not_served)
from .coordinates import withhold_zero_pairs
from . import _parcel_operand
from . import _parallel_waves
from .population import attach as attach_population, population_records
from .sampling import (attach as attach_sampling, check_cluster_identity,
                       outermost_call, sampling_records)
from .recall import attach as attach_recall, recall_records
from . import missing_codes as _missing_codes
from .derivations import (attach as attach_derivations, records_for as _derivation_records_for,
                          call_inputs as _call_derivation_inputs,
                          COLUMN as _DERIVATION_COLUMN,
                          union_keys_by_group as _union_derivation_keys_by_group)
import importlib.util
import hashlib
import secrets
import inspect
import logging
from enum import Enum
import os
import re
import stat
import warnings
from pathlib import Path
import shutil
import subprocess
import tempfile
import json
from dataclasses import dataclass, field
from functools import cached_property, lru_cache
from itertools import chain
from sys import stderr
import sys
from ._dvc_runtime import DVCMetadataCompatibilityError, RuntimeDVCRepo as Repo
from dvc.exceptions import DvcException, PathMissingError
from botocore.exceptions import (
    ConnectionClosedError, ConnectTimeoutError, EndpointConnectionError,
    NoCredentialsError, ReadTimeoutError,
)
from pyarrow.lib import ArrowInvalid
from datetime import datetime
from typing import Any, Callable, Iterable, Mapping
from contextlib import ExitStack, contextmanager, nullcontext, redirect_stdout
from contextvars import ContextVar

logger = logging.getLogger(__name__)

JSON_CACHE_METHODS = {'panel_ids', 'updated_ids'}


def _read_crosswalk_json(path: Path, method_name: str):
    """Decode only a present JSON candidate, never select a different one."""
    def invalid(reason):
        # ID keys and targets are not useful in a format diagnostic.
        return CrosswalkFormatError(f'{path.name}: {reason}')

    def unique_object(pairs):
        obj = dict(pairs)
        if len(obj) != len(pairs):
            raise invalid('JSON object duplicates a key')
        return obj

    with path.open('r', encoding='utf-8') as source:
        obj = json.load(source, object_pairs_hook=unique_object)
    if not isinstance(obj, dict):
        raise invalid('expected a JSON object')
    if method_name == 'updated_ids':
        for mapping in obj.values():
            if not isinstance(mapping, dict):
                raise invalid('wave mapping must be a JSON object')
            if any(not isinstance(target, str) for target in mapping.values()):
                raise invalid('updated ID must be a string')
    return obj

# Reserved values on the ``u`` index level that are framework sentinels, not
# survey unit labels: ``'kg'`` is the kg-conversion tag emitted by
# food_quantities/food_prices; ``'Value'`` marks LCU-only goods.  A country's
# ``#+name: u`` categorical table must not remap these on *derived* food
# tables (GH #361) — see ``_apply_categorical_mappings(protect_u_sentinels=)``.
#: Directory that must be on a build subprocess's ``PYTHONPATH`` for
#: ``import lsms_library`` to resolve to *this* package rather than whichever
#: checkout the interpreter's ``.pth`` files happen to pin.  Derived from this
#: module's own location, so it is correct for a git clone, a worktree and a
#: pip install alike, and -- unlike ``countries_root()`` -- it is unaffected by
#: the ``LSMS_COUNTRIES_ROOT`` override (GH #436), which may point at a config
#: tree in a different checkout entirely.
_PACKAGE_PARENT = Path(__file__).resolve().parent.parent


def _script_subprocess_env(*extra_pythonpath: str | Path) -> dict[str, str]:
    """Environment for a Make/wave-script subprocess on the build path.

    Every build that shells out must hand the child the SAME library it is
    itself running, or the child silently builds against another checkout.
    That is the write side of the ``.pth`` trap (GH #803): ``to_parquet`` ->
    ``_resolve_data_path`` only redirects a script's output under
    :func:`data_root` when the script's file lies under the *imported*
    package's ``countries_root()``, so a child that imports a different
    checkout writes its parquet in-tree, where nothing will ever read it.

    Both shell-out sites now build their environment here, because they did
    not agree and the disagreement was invisible:

    * ``Wave.grab_data``'s legacy wave-level fallback set ``PATH`` and
      ``LSMS_DATA_DIR`` but no ``PYTHONPATH`` at all;
    * ``Country.run_make_target``'s ``build_env`` set ``PYTHONPATH`` to
      ``countries_root()`` -- which is NOT importable as ``lsms_library`` and
      therefore, measured, leaves the child importing exactly what it would
      have imported with no ``PYTHONPATH`` set.  It looked like a guard and
      was not one.

    ``_PACKAGE_PARENT`` is prepended so it wins over any inherited entry;
    anything already on ``PYTHONPATH`` is preserved after it, as are any
    *extra_pythonpath* entries a caller needs (``run_make_target`` passes
    ``countries_root()``, which it has always put there).
    """
    env = os.environ.copy()
    bin_dir = os.path.dirname(sys.executable)
    env["PATH"] = bin_dir + os.pathsep + env.get("PATH", "")

    parts = [str(_PACKAGE_PARENT), *(str(p) for p in extra_pythonpath)]
    inherited = env.get("PYTHONPATH", "")
    for entry in inherited.split(os.pathsep):
        if entry and entry not in parts:
            parts.append(entry)
    env["PYTHONPATH"] = os.pathsep.join(parts)

    # PYTHONSAFEPATH must NOT reach the child.  It removes the script's own
    # directory from sys.path, and 338 wave/country scripts under countries/
    # import a sibling module by bare name (``from ethiopia import Waves``,
    # ``from malawi import ...``) -- that spelling resolves ONLY through the
    # script-dir entry.  Measured: with it set, `Ethiopia/_/food_coping.py`
    # dies with ``ModuleNotFoundError: No module named 'ethiopia'``.
    #
    # The controllers that spawn these children set it deliberately, because it
    # is what makes PYTHONPATH authoritative for THEM (bin/coverage_lib.sh,
    # bin/coverage_reseed_shard.sbatch).  Since this function copies os.environ,
    # it inherited into every child.  Stripping it here is the narrow fix: the
    # child's import identity is already pinned by _PACKAGE_PARENT leading
    # PYTHONPATH above, so it needs no help from safe-path mode, while its
    # sibling imports need the script dir that safe-path mode removes.
    #
    # This would have been SILENT: coverage_matrix.py grades any build
    # exception as a 'broken' cell, so the job exits 0 and publishes a snapshot
    # in which every script-path cell has flipped to broken.
    env.pop("PYTHONSAFEPATH", None)
    # A nested compiler must not inherit its caller's output handoff.
    env.pop(_WAVE_RESULT, None)
    env.pop(_WAVE_RESULT_PARENT, None)
    env.pop(_datetime_parse._DATE_SCRIPT_RECEIPTS, None)
    env.pop(_WAVE_STAMP_ENV, None)  # GH #2079: a launcher sets its own

    env.setdefault("PYTHON", sys.executable)
    env["LSMS_DATA_DIR"] = str(data_root())
    return env


def _make_target_is_missing(diagnostics: str | bytes, target: str | Path) -> bool:
    """Positive GNU Make evidence that the requested target has no rule.

    Shared by the GH #1039 rule probe and GH #1288 strict country runner
    (ledger 1288 §2/§4). A missing prerequisite means a broken existing rule,
    and a nested make's no-rule message followed by a recipe failure does too.
    The rule probe and strict caller use the C locale; unfamiliar
    diagnostics on any route are never absence.
    """
    if isinstance(diagnostics, bytes):
        # Classify a copy; the original bytes remain on CalledProcessError and
        # are replayed without decoding/newline translation by the runner.
        diagnostics = diagnostics.decode("utf-8", errors="replace")
    lines = [line for line in diagnostics.splitlines() if line.strip()]
    no_rule = [line for line in lines if "No rule to make target" in line]
    if not no_rule or any("needed by" in line for line in no_rule):
        return False
    # Extra diagnostics may be a failed recipe (including a recursive Make),
    # or an error we cannot classify. Neither proves that this target lacks
    # a rule. Fail closed instead of recovering from an unknown failure.
    if len(lines) != len(no_rule):
        return False
    # Match the quoted name exactly: a longer prerequisite/target sharing its
    # prefix is not evidence about the requested target. Older GNU Make uses
    # an opening backtick and a closing apostrophe under the C locale.
    missing = (r"\*\*\* No rule to make target [`']" + re.escape(str(target))
               + r"'\.\s+Stop\.\s*$")
    return all(re.search(missing, line) is not None for line in no_rule)


def _reemit_make_stderr(diagnostics: str | bytes) -> None:
    """Keep Make diagnostics on stderr, including native non-UTF8 bytes."""
    if isinstance(diagnostics, bytes):
        binary = getattr(sys.stderr, "buffer", None)
        if binary is not None:
            sys.stderr.flush()
            binary.write(diagnostics)
            binary.flush()
        else:
            # A caller's text-only redirect has no byte stream. Retain an
            # explicit escaped representation instead of losing the failure
            # to UnicodeDecodeError or silently dropping undecodable bytes.
            sys.stderr.write(diagnostics.decode("utf-8", errors="backslashreplace"))
    else:
        sys.stderr.write(diagnostics)


_NO_MAKE_WARNED = False

# Only the reviewed Niger wave recipe may report a cold strict parse failure.
_NIGER_COLD_MONTH_ERROR = "_LSMS_NIGER_COLD_MONTH_ERROR"
_NIGER_CROP_MAKE_DIGEST = "59812b5bb240b8b3a72b87e232a071a5c13eab6ecc4c86fb0d0946f48fb6ae10"


_MAKE_WRAPPER_LINE = re.compile(
    r"^make(?:\[\d+\])?:\s*(?:\*\*\*|(?:Entering|Leaving) directory\b)"
)


def _child_stderr_note(diagnostics: str | bytes | None) -> str | None:
    """Summarize a failed wave-script child's trailing stderr lines (GH #2257)."""
    if not diagnostics:
        return None
    text = (diagnostics.decode("utf-8", errors="replace")
            if isinstance(diagnostics, bytes) else str(diagnostics))
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    if not lines:
        return None
    body = [ln for ln in lines if not _MAKE_WRAPPER_LINE.match(ln)]
    tail = (body or lines)[-3:]
    summary = " | ".join(tail)
    if len(summary) > 400:
        summary = "..." + summary[-397:]
    return f"child stderr: {summary}"


def _run_wave_script_command(cmd, cwd, env, *, niger_cold_month=False):
    """Relay one owned child error without touching its public output."""
    def _invoke(extra_kwargs=None):
        opts = {"stderr": subprocess.PIPE}
        if extra_kwargs:
            opts.update(extra_kwargs)
        try:
            completed = subprocess.run(cmd, cwd=cwd, check=True, env=env, **opts)
        except subprocess.CalledProcessError as failed:
            if failed.stderr:
                _reemit_make_stderr(failed.stderr)
                note = _child_stderr_note(failed.stderr)
                if note:
                    failed.add_note(note)
            raise
        if completed.stderr:
            _reemit_make_stderr(completed.stderr)

    if niger_cold_month:
        try:
            result = tempfile.TemporaryFile()
        except OSError:
            pass  # The normal invocation still works without a result channel.
        else:
            with result:
                fd = result.fileno()
                st = os.fstat(fd)
                env = {**env, _NIGER_COLD_MONTH_ERROR: f"{fd}:{st.st_dev}:{st.st_ino}"}
                try:
                    _invoke({"pass_fds": (fd,)})
                except subprocess.CalledProcessError as failed:
                    try:
                        result.seek(0)
                        payload = result.read(8193)
                        reports = json.loads(payload.decode("utf-8")) if len(payload) <= 8192 else None
                        if not isinstance(reports, list) or len(reports) != 1:
                            raise ValueError("expected exactly one report")
                        _datetime_parse._require_crop_month_reports(
                            reports, {"2014-15": "2014-15"}, "Niger")
                        report = reports[0]
                        examples = report.get("examples", {})
                        if (report.get("from_cache") or not _datetime_parse._warn_worthy(report)
                                or not isinstance(examples, dict)
                                or any(k not in (*_datetime_parse._PARTITION, "outside_window")
                                       or not isinstance(v, list)
                                       or len(v) > 3 or any(not isinstance(s, str) for s in v)
                                       for k, v in examples.items())):
                            raise ValueError("expected an original cold report")
                    except (OSError, ValueError, RecursionError, DatetimeParseError):
                        raise failed from None
                    try:
                        _datetime_parse._record_datetime_report(report)
                    except DatetimeParseError as typed:
                        raise typed from failed
                    raise  # A report that does not trigger strict refusal is not proof.
                return
    _invoke()


def _build_wave_script_target(make_dir: Path, wave_target: Path, *,
                              force: bool = False) -> None:
    """Build one wave's script-path parquet: ``make`` if installed, else the
    wave script itself (GH #968).

    ``make_dir`` is the country's ``_/`` (where the Makefile lives) and
    ``wave_target`` the wave-relative target, ``<wave>/_/<table>.parquet``.
    Raises ``subprocess.CalledProcessError`` when the build fails, as the
    inline ``make`` call it replaces did.

    **Without make.**  ``Wave.grab_data`` used to call ``make`` unguarded, so
    on any machine without it every wave-script table raised
    ``FileNotFoundError`` and the ``try_script`` fallback further down was
    never reached.  The direct run is equivalent to the Makefile rule it
    replaces, for every wave target in the corpus (measured 2026-09-29): all
    87 wave-level rules in the 21 country Makefiles have the recipe
    ``(cd $(@D) && python ./<table>.py)``, and none has a generated file as a
    prerequisite -- only scripts and ``.org`` sources -- so there is nothing
    ``make`` would build first.

    **Why this is excluded from the build fingerprint**
    (``_build_registry._EXCLUDED_CALLABLES``).  It decides only WHICH runner
    executes the wave script; the bytes written are the script's.  The script
    text and the wave's other inputs are already in ``Wave._input_hash``; the
    country ``_/Makefile`` is not (it is the Country key's ``cmake=``), and
    GH #2079's launch stamp (:func:`_script_wave_key`) adds it.  Keeping the
    invocation out of the fingerprint
    means a later change to it -- a platform fix, a flag -- does not
    cold-rebuild the corpus, as the #964 ``as_posix`` fix did when this code
    still sat inline in ``grab_data``.
    """
    global _NO_MAKE_WARNED
    env = _script_subprocess_env()
    env.pop(_NIGER_COLD_MONTH_ERROR, None)
    _stamp_child_env(env)  # GH #2079
    _date_script_receipts(env, make_dir.parent.name, wave_target.stem,
                          wave_target.parent.parent.name)
    niger_cold_month = (
        sys.platform == "linux" and not force and _date_strict()
        and make_dir.name == "_" and make_dir.parent.name == "Niger"
        and wave_target == Path("2014-15/_/crop_production.parquet")
        and _datetime_parse._STRICT_DATE_REQUEST.get() is None
        and _OWNED_WAVE_SCOPE.get() is None
        and not any(env.get(k) for k in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS'))
        and _wave_leaf_make_digest(make_dir / "Makefile") == _NIGER_CROP_MAKE_DIGEST
    )
    if shutil.which("make", path=env.get("PATH")):
        cmd = ["make", "-s"]
        if force:
            cmd.append("-B")
        jobs_flag = _make_jobs_flag()
        if jobs_flag:
            cmd.append(jobs_flag)
        # as_posix: on Windows str() gives '..\\wave\\_\\t.parquet'; make
        # matches the rule, but its recipe's `cd $(@D)` runs in sh, which
        # reads the backslashes as escapes (GH #964).
        cmd.append("../" + wave_target.as_posix())
        _run_forced_note(cmd, make_dir, env, niger_cold_month, force, make_dir, wave_target)
        return

    script = (make_dir.parent / wave_target).with_suffix(".py")
    if not script.exists():
        raise FileNotFoundError(
            f"make is not installed and there is no wave script to run "
            f"instead: {script}")
    if not _NO_MAKE_WARNED:
        _NO_MAKE_WARNED = True
        warnings.warn(
            "make is not on PATH: building script-path tables by running each "
            "wave's script directly (equivalent for wave targets; GH #968). "
            "Install GNU make (on Windows: environment-windows.yml) for "
            "country-level targets.", RuntimeWarning, stacklevel=3)
    _run_forced_note([sys.executable, f"./{script.name}"], script.parent,
                     env, niger_cold_month, force, make_dir, wave_target)


def _run_forced_note(cmd, cwd, env, niger_cold_month, force, make_dir, wave_target):
    """Run one wave-script command; when the read gate forced the build, say
    why on the failure (PR #2225, F4: a Makefile with no rule for the target
    used to fail with no mention of it).

    The cause is the gate's own record (``_WAVE_GATE_REFUSAL``), passed
    separately from *force*, and consumed here: a caller whose *force* does
    not come from the gate (Niger's ``wave_producers.py``, which always
    forces its leaves) finds no record for its target and gets no note
    (PR #2225 round-2 review, N1)."""
    record = _WAVE_GATE_REFUSAL.get()
    _WAVE_GATE_REFUSAL.set(None)
    refused = (record[1] if force and record is not None
               and record[0] == os.path.abspath(make_dir.parent / wave_target) else None)
    try:
        _run_wave_script_command(cmd, cwd, env, niger_cold_month=niger_cold_month)
    except subprocess.CalledProcessError as failed:
        if refused is not None:
            failed.add_note(
                f"{make_dir.parent.name}/{wave_target.as_posix()}: the read gate "
                f"forced this build ({refused}); it failed, and any refused file "
                f"was left in place, unserved (GH #2079).")
        raise


# PR #2225 round-2 review, N1: why the script-path read gate left grab_data to force
# a build -- (absolute in-tree Make target, causes) -- set by the excluded gate
# (Wave._fresh_script_parquet) on every call and consumed by the next
# _build_wave_script_target, whose failure note names the causes.  Kept apart
# from ``force``, which Niger's wave_producers.py sets on every leaf it builds,
# so only a build the gate forced says the gate forced it.  Out of band, like
# _PROVEN_WAVE_OUTPUTS: the call between the two is in the fingerprinted
# Wave.grab_data, which must not change.
_WAVE_GATE_REFUSAL: ContextVar = ContextVar("lsms_wave_gate_refusal", default=None)

@dataclass
class _WaveFallbackProbe:
    """A parent may still build this wave with its script (#1590, #1440)."""

    wave: Wave
    table: str
    deferred_warning: str | None = None


_PENDING_WAVE_FALLBACK: ContextVar[_WaveFallbackProbe | None] = ContextVar(
    "lsms_pending_wave_fallback", default=None
)


@contextmanager
def _wave_fallback_probe(wave, table, *, enabled=True):
    """Scope a script fallback to one getter. Direct Wave calls still warn."""
    probe = _WaveFallbackProbe(wave, table) if enabled else None
    token = _PENDING_WAVE_FALLBACK.set(probe)
    try:
        yield probe
    finally:
        _PENDING_WAVE_FALLBACK.reset(token)


# GH #1829 (ruling 2026-12-01, option B): the wave outputs one public table
# request has already produced for its proven-empty check, keyed on
# ``(country, table, absolute managed wave output)`` and holding the path of the
# producer's retained copy (the GH #1748 handoff).  Set only for the duration
# of :meth:`Country._serve_with_proven_empty_visits`; read only by the excluded
# script-path read gate (:meth:`Wave._fresh_script_parquet`) through
# :func:`_handed_wave_output`, so when the request is not wholly proved empty
# the ordinary builder reads those bytes instead of running the wave script a
# second time.  Out of band, like ``_LABEL_SELECTION``: the builder lives in
# the fingerprinted ``_aggregate_wave_data`` and must not change.
_PROVEN_WAVE_OUTPUTS: ContextVar = ContextVar("lsms_proven_wave_outputs", default=None)


def _wave_leaf_make_digest(path: Path) -> str | None:
    """Fingerprint the reviewed operational Make text, not inert comments."""
    # Ordinary GNU Make selects either of these before Makefile. Even an
    # unreadable or nonregular alternate is not the reviewed control file.
    for name in ('GNUmakefile', 'makefile'):
        try:
            path.with_name(name).lstat()
        except FileNotFoundError:
            continue
        except OSError:
            return None
        return None
    try:
        if path.is_symlink():
            return None
        lines = path.read_bytes().splitlines(keepends=True)
    except OSError:
        return None
    digest = hashlib.sha256()
    continued = False
    for line in lines:
        ends_continuation = line.rstrip(b'\r\n').endswith(b'\\')
        # Recipe comments and comments inside a logical continued line can
        # affect shell execution. Do not normalize those or any executable text.
        if continued or ends_continuation or not line.startswith(b'#'):
            digest.update(line)
        continued = ends_continuation
    return digest.hexdigest()


_MALAWI_CROP_MONTH = ("Malawi", "crop_production", "2016-17")


def _malawi_crop_month_owner(wave):
    """Exact single-folder script owner, independent of Country Make/stages."""
    folder = wave.file_path
    script = folder / "_" / "crop_production.py"
    if (wave.year != "2016-17" or wave.wave_folder != wave.year
            or folder != wave.country.file_path / wave.year
            or folder.is_symlink() or script.parent.is_symlink()
            or not script.is_file() or script.is_symlink()
            or "crop_production" in wave.resources):
        return False
    return not wave.country._resolve_materialize_stages("crop_production", [wave.year])


def _malawi_ordinary_crop_month(country, table):
    return ((country, table) == _MALAWI_CROP_MONTH[:2] and _date_strict()
            and os.getenv("LSMS_BUILD_BACKEND", "dvc").lower() == "dvc")


def _owned_wave_identity(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)


@dataclass(frozen=True)
class _OwnedWaveArtifact:
    """An actual decoded descriptor, retained in the Wave result relay."""

    opening_key: str
    folder: str
    identity: tuple[int, int, int, int]


@dataclass
class _OwnedWaveScope:
    """One Country request's admitted leaves, opening key and retained files."""

    country: Country
    table: str
    opening_key: str
    make_digest: str
    scripts: dict[str, str]
    retained: dict[Path, tuple]
    artifacts: dict[str, Path] = field(default_factory=dict)
    slots: dict[str, Path] = field(default_factory=dict)

    def admits(self, wave, table, script):
        digest = self.scripts.get(wave.wave_folder)
        return (self.country is wave.country and self.table == table
                and digest is not None and not script.is_symlink()
                and not any(os.getenv(k) for k in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS'))
                and _wave_leaf_make_digest(self.country.file_path / '_' / 'Makefile') == self.make_digest
                and cached_file_hash(script) == digest)

    def record(self, wave, retained):
        # A folder cannot combine evidence from two producer invocations.
        folder = wave.wave_folder
        if folder in self.artifacts:
            return
        try:
            if not retained.is_symlink() and retained.is_file():
                self.retained[retained] = _owned_wave_identity(retained.stat())
                self.artifacts[folder] = retained
        except OSError:
            pass  # absent or unreadable retained output is not authority

    def consumed(self, wave, table, retained, opened) -> _OwnedWaveArtifact | None:
        folder = wave.wave_folder
        identity = self.retained.get(Path(retained))
        if (self.country is wave.country and self.table == table
                and self.artifacts.get(folder) == Path(retained)
                and identity is not None
                and identity == _owned_wave_identity(os.fstat(opened.fileno()))
                and self.admits(wave, table, wave.file_path / '_' / f'{table}.py')):
            return _OwnedWaveArtifact(self.opening_key, folder, identity)
        return None

    def hold_shared_slots(self, waves, held):
        """Parent-cleaned #1748 destinations for grouped ordinary siblings."""
        groups = _parallel_waves.group_waves_by_target(waves, self.country.wave_folder_map)
        for visits in groups:
            if len(visits) < 2:
                continue
            wave = self.country[visits[0]]
            folder = wave.wave_folder
            if (folder in self.artifacts or folder not in self.scripts
                    or self.table not in wave.data_scheme or wave.resources.get(self.table)):
                continue
            public = wave._script_parquet_candidates(self.table)[0].absolute()
            try:
                public.parent.mkdir(parents=True, exist_ok=True)
                directory = held.enter_context(tempfile.TemporaryDirectory(
                    prefix=_WAVE_HANDOFF_PREFIX, dir=public.parent))
            except OSError:
                continue  # no shared custody; ordinary Wave handling can still read
            self.slots[folder] = Path(directory) / public.name

    def open_ordinary_sibling(self, wave, table, held):
        """Decode the same private file, not whatever the public name serves."""
        if self.country is not wave.country or self.table != table:
            return None, None
        folder = wave.wave_folder
        path = self.slots.get(folder)
        if path is None or self.artifacts.get(folder) != path:
            return None, None
        try:
            opened = held.enter_context(path.open('rb'))
        except OSError:
            return None, None
        return (path, opened) if self.consumed(wave, table, path, opened) else (None, None)

    def valid_physical_frame(self, wave, frame):
        """The completed physical output, before fabricating t or slicing a visit."""
        scheme = self.country._materialization_entry(self.table)
        index = list(frame.index.names)
        present = set(index) | set(map(str, frame.columns))
        required_index = set(_declared_index_levels(scheme)) | {'t'}
        return (not frame.empty and required_index <= set(index)
                and set(_required_scheme_columns(scheme)) <= present
                and all(frame.index.get_level_values(level).notna().all()
                        for level in required_index)
                and frame.index.get_level_values('t').isin(
                    _logical_folder_visits(self.country, wave.wave_folder)).all())


def _select_wave_rows(frame, wave):
    """Use the same logical labels for filtering and coverage (#1748)."""
    labels = frame.index.get_level_values('t')
    if isinstance(wave, str) and not isinstance(labels.dtype, pd.StringDtype):
        # Some scripts write a physical year as an integer. Keep string
        # labels as they are, including any significant leading zeroes.
        aliases = {value: wave for value in labels.unique()
                   if isinstance(value, (int, np.integer)) and str(value) == wave}
        if aliases:
            frame = frame.rename(index=aliases, level='t')
            labels = frame.index.get_level_values('t')
    return frame[labels == wave]


def _logical_folder_visits(country, folder):
    return {str(w) for w in country.waves if country.wave_folder_map.get(w, w) == folder}


def _physical_household_keys(frame, country, table, wave, folder):
    """Make script keys available before the panel ID walk (#2095).

    A Make retry may invoke another ordinary Wave reader. Both readers must
    check the physical result before either can assign a visit or publish.
    Preserve the existing handling of empty results and non-panel tables.
    """
    if not len(frame) or not getattr(country, '_updated_ids_cache', None):
        return frame
    scheme = country._materialization_entry(table)
    if not {'t', 'i'}.issubset(_declared_index_levels(scheme)):
        return frame
    columns = [k for k in ('t', 'i') if k in frame.columns and k not in frame.index.names]
    if columns:
        # A default row counter is not part of the producer's keys.
        counter = isinstance(frame.index, pd.RangeIndex) and frame.index.name is None
        frame = frame.set_index(columns, append=not counter)
    if 't' not in frame.index.names:
        if _logical_folder_visits(country, folder) != {str(wave)}:
            raise LostWaveError(
                f"{country.name}/{table}/{wave}: household rows from a shared wave "
                "folder require an explicit t", country.name, table, [wave])
        frame = pd.concat([frame], keys=[wave], names=['t'])
    for key in ('t', 'i'):
        if (frame.index.names.count(key) != 1 or key in frame.columns
                or frame.index.get_level_values(key).hasnans):
            raise LostWaveError(
                f"{country.name}/{table}/{wave}: missing or ambiguous household key {key}",
                country.name, table, [wave])
    return frame


_OWNED_WAVE_SCOPE: ContextVar[_OwnedWaveScope | None] = ContextVar(
    "lsms_owned_wave_scope", default=None)


@dataclass
class _EthiopiaEmptyCropRead:
    """Evidence recorded only during the selected stock Wave getter."""

    wave: str
    physical_zero: bool = False


_ETHIOPIA_EMPTY_CROP_READ: ContextVar[_EthiopiaEmptyCropRead | None] = ContextVar(
    "lsms_ethiopia_empty_crop_read", default=None)


def _run_retained_wave_leaf(script, retained, config_root=None):
    """The #1748 direct-child launch, with the immediate parent bound."""
    env = _script_subprocess_env(*(() if config_root is None else (config_root,)))
    _date_script_receipts(env, script.parent.parent.parent.name, script.stem,
                          script.parent.parent.name)
    env.update({_WAVE_RESULT: str(retained), _WAVE_RESULT_PARENT: str(os.getpid())})
    _stamp_child_env(env)  # GH #2079
    subprocess.run([sys.executable or "python3", str(script)], cwd=script.parent,
                   check=True, env=env)


def _handed_wave_output(country: str, request: str, candidates):
    """This request's retained wave output for *candidates*, or ``None``.

    Returns ``(retained path, None, False)`` in the shape of
    :meth:`Wave._fresh_script_parquet`.  The frame is deliberately ``None``:
    ``grab_data`` then decodes the file with its own fingerprinted reader, so
    whatever the builder caches is decoded by build-path code, never by this
    excluded helper.  The retained copy lives until the request scope closes,
    and ``grab_data`` replays its stamps from it.

    If the retained copy has gone (its private directory removed during the
    request), there is no hand-off: ``None`` sends ``grab_data`` down its
    ordinary Make route, which rebuilds the output as it would on development.

    The builder's descent first evicts hashless wave outputs
    (``_evict_hashless_wave_caches``).  If the managed output is then absent,
    the producer's own published file is put back, exactly as a ``grab_data``
    Make run would have left it.  A sibling visit's legacy fallback in the same
    request then finds it, as on the ordinary route, instead of descending to
    the country rule.  Both forms create the name exclusively, so a file
    another writer published there first is never replaced: a hard link to
    the retained copy (as #1748 made it), or, where the filesystem has no hard
    links, an ``O_EXCL`` create filled with a copy of its bytes.  That copy
    form has one residual window: until the copy completes, a concurrent
    reader of the name can see a partial file.  The standard library offers no
    publication that is both atomic and no-clobber without hard links
    (``renameat2(RENAME_NOREPLACE)`` is not exposed), and an atomic replace
    could clobber a racing writer, so no-clobber is the one kept.

    Hard links: the retained copy shares its inode with the published file.
    The library's writers replace files atomically (``to_parquet``), which
    leaves the retained bytes intact; a foreign writer that rewrote the
    managed path IN PLACE, non-atomically, would rewrite them too.
    """
    outputs = _PROVEN_WAVE_OUTPUTS.get()
    if not outputs:
        return None
    for candidate in candidates:
        public = Path(candidate).absolute()
        retained = outputs.get((country, request, str(public)))
        if retained is None or not retained.is_file():
            continue
        if not public.exists():
            try:
                os.link(retained, public)
            except FileExistsError:
                pass
            except OSError:  # no hard links on this filesystem
                _publish_copy_exclusively(retained, public)
        return retained, None, False
    return None


def _publish_copy_exclusively(source: Path, public: Path) -> None:
    """Create *public* only if absent and fill it with *source*'s bytes (GH #1829).

    ``O_EXCL`` makes the create itself no-clobber.  A failed copy removes only
    the file this call created (same device and inode), never a replacement.
    """
    try:
        fd = os.open(public, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o666)
    except FileExistsError:
        return  # another writer published first; keep its file
    with os.fdopen(fd, 'wb') as sink:
        created = os.fstat(sink.fileno())
        try:
            with open(source, 'rb') as stream:
                shutil.copyfileobj(stream, sink)
        except BaseException:
            try:
                current = public.stat()
                if (current.st_dev, current.st_ino) == (created.st_dev, created.st_ino):
                    public.unlink()
            except OSError:
                pass
            raise


def _reject_unreadable_cache(path: Path, observed, error: Exception, *,
                             require_removal: bool = True,
                             auxiliary_method: str | None = None,
                             source_candidate: Path | None = None) -> None:
    """Reject only the observed managed entry; never a replacement or source.

    Caller supplies its existing data_root cache path. No recursive cleanup,
    raw/L1 deletion, symlink-target deletion or generic get_dataframe recovery.
    Reader failure is evidence of unreadability, not physical byte damage.
    """
    root = data_root().absolute()
    try:
        parts = path.absolute().relative_to(root).parts
    except ValueError:
        raise error
    owned_shape = ((len(parts) == 3 and parts[1] == 'var')
                   or (len(parts) == 4 and parts[2] == '_'))
    if auxiliary_method is not None:
        # Only the two runtime crosswalk caches opt into the country _/ tier.
        # Their in-tree alternatives and declared sources remain sources.
        owned_shape = (auxiliary_method in JSON_CACHE_METHODS
                       and len(parts) == 3 and parts[1] == '_'
                       and parts[2] == f'{auxiliary_method}.parquet')
        source_candidate = countries_root() / parts[0] / '_' / path.name if parts else None
    if source_candidate is not None:
        sidecar = path.with_name(path.name + '.dvc')
        source_sidecar = source_candidate.with_name(source_candidate.name + '.dvc')
        if (path.resolve() != root.resolve().joinpath(*parts)
                or path.resolve().is_relative_to(countries_root().resolve())
                or sidecar.exists() or sidecar.is_symlink()
                or source_sidecar.exists() or source_sidecar.is_symlink()
                or (source_candidate.exists() and path.exists()
                    and path.samefile(source_candidate))):
            raise error
    if (not owned_shape or path.suffix != '.parquet' or path.is_symlink()
            or not path.resolve().is_relative_to(root.resolve())):
        raise error
    try:
        current = path.lstat()
    except FileNotFoundError:
        warnings.warn(f'Unreadable managed cache at {path} ({error!r}); '
                      'entry disappeared; rebuilding through the normal route',
                      UserWarning, stacklevel=3)
        return
    # A cache-shaped name can alias an absent source's L1 inode. Ordinary L2
    # writers/private copies do not require hardlinks; never unlink an alias.
    if observed.st_nlink > 1 or current.st_nlink > 1:
        raise error
    fields = ('st_dev', 'st_ino', 'st_size', 'st_mtime_ns', 'st_ctime_ns')
    if any(getattr(current, field) != getattr(observed, field) for field in fields):
        raise RuntimeError(f'Managed cache changed while rejecting unreadable entry: {path}') from error
    try:
        path.unlink()
    except FileNotFoundError:
        warnings.warn(f'Unreadable managed cache at {path} ({error!r}); '
                      'entry disappeared; rebuilding through the normal route',
                      UserWarning, stacklevel=3)
        return
    except OSError as unlink_error:
        if require_removal:
            raise unlink_error from error
        # YAML builds directly from source and can return the healthy RAM
        # frame even when the existing best-effort cache write also fails.
        warnings.warn(f'Unreadable managed cache at {path} ({error!r}); '
                      f'could not remove it ({unlink_error!r}); rebuilding '
                      'from source with the existing best-effort cache write',
                      UserWarning, stacklevel=3)
        return
    warnings.warn(f'Unreadable managed cache at {path} ({error!r}); '
                  'rebuilding through the normal route', UserWarning, stacklevel=3)


_RESERVED_U_SENTINELS = frozenset({'kg', 'Value'})

# Derived food tables whose ``u`` level can carry the reserved sentinels.
_U_SENTINEL_PROTECTED_METHODS = frozenset({'food_quantities', 'food_prices'})


# ---------------------------------------------------------------------------
# Query-time label selection (GH #682 / #685)
#
# Two DIFFERENT faces of the same user-facing ``labels=`` affordance:
#
#   * fine -> coarse (food).  ``labels='Aggregate'`` renames the ``j`` index
#     from ``Preferred Label`` to ``Aggregate Label``.  Each item has exactly
#     one Preferred Label, so canonical -> variant is a FUNCTION and can be
#     applied to the finished frame.  That is :meth:`Country._relabel_j`.
#
#   * coarse -> fine (everything else, e.g. ``Rural``).  Here ``Preferred
#     Label`` is the COARSE end: two canonical values against a seven-way
#     settlement ladder.  Keying the rename on ``Preferred Label`` is
#     last-row-wins garbage -- measured, ``{'Urban': 'Medium Town',
#     'Rural': 'Other'}``.  The fine information only exists BEFORE
#     :meth:`Country._apply_categorical_mappings` collapses the raw code onto
#     ``Preferred Label``, so the selection has to happen THERE, keyed on the
#     raw code.  See ``docs/guide/label-selection.md``.
#
# The request therefore has to reach ``_apply_categorical_mappings``, which
# sits inside ``_finalize_result``, which is called from inside
# ``_aggregate_wave_data``.  ``_aggregate_wave_data`` carries
# ``@build_transform()``: its source AST is folded into every
# ``lsms_cache_hash`` (``_build_registry.build_transforms_fingerprint``).
# Adding even one defaulted keyword argument to its signature was measured to
# move the fingerprint for EVERY table -- a corpus-wide rebuild for a
# read-path feature that cannot change a single cached byte.  So that one hop
# is carried out of band by the ContextVar below rather than by a parameter.
# ``_finalize_result`` and ``_apply_categorical_mappings`` do take an explicit
# ``labels=``; the normal finalizer subtree stays outside the build closure
# (``_finalize_result`` is in ``_build_registry._EXCLUDED_CALLABLES`` by name).
#
# The stored value is ``(method_name, {target: variant})``.  The method name is
# load-bearing, not decoration: ``_finalize_result`` RE-ENTERS itself via
# ``_join_v_from_sample`` / ``_location_lookup``, and without the check a
# selection requested for ``household_roster`` would also be applied to the
# ``sample`` frame fetched underneath it.
# ---------------------------------------------------------------------------
_LABEL_SELECTION: ContextVar = ContextVar("lsms_label_selection", default=None)

# GH #1710: the Value-only view needs to distinguish an absent measure
# from one that was supplied but has no observations. Keep that request
# out of the cache key for the same reason as _LABEL_SELECTION.
_AGGREGATE_ASSETS: ContextVar = ContextVar("lsms_aggregate_assets", default=None)


class _OrdinaryCountryProducer(Enum):
    """Known producer custody, distinct from completed waves or food receipts."""

    YAML_WAVES = "yaml-waves"
    OWNED_STANDALONE = "owned-standalone"
    OWNED_WAVE_LEAVES = "owned-wave-leaves"
    OWNED_WITH_PHYSICAL_ABSENCES = "owned-with-physical-absences"


@dataclass
class _FoodAcquiredEmptyEvidence:
    """A private receipt passed only to the canonical invocation that owns it."""

    requested: frozenset[str]
    frame: pd.DataFrame | None = None


def _typed_food_acquired_empty(frame, scheme) -> bool:
    return (isinstance(frame, pd.DataFrame) and frame.empty
            and {'t', 'i', 'j'} <= set(frame.index.names)
            and 'Expenditure' in frame.columns
            and set(_required_scheme_columns(scheme)) <= set(frame.index.names) | set(frame.columns))


def _recover_food_expenditure_clusters(result: pd.DataFrame,
                                       acquired: pd.DataFrame) -> pd.DataFrame:
    """Fill gaps left by the sample join from unanimous food records (#2001).

    Both frames use the served household ids. A missing cluster on *any*
    acquisition makes that wave-household ineligible, even if that line
    contributed no money. Never split a sum or add a missing index level.
    """
    keys = ['t', 'i']
    levels = [*keys, 'v']
    if not set(levels) <= set(result.index.names) & set(acquired.index.names):
        return result
    clusters = result.index.get_level_values('v')
    missing = clusters.isna()
    if not missing.any():
        return result

    # Keep NA in the distinct triples until disagreements are ruled out.
    evidence = pd.DataFrame({k: acquired.index.get_level_values(k) for k in levels})
    triples = evidence.drop_duplicates().dropna(subset=keys)
    triples = triples.astype({'t': str, 'i': str})  # as in _join_v_from_sample
    unique = triples.drop_duplicates(keys, keep=False).dropna()
    wanted = pd.MultiIndex.from_arrays(
        [result.index.get_level_values(k)[missing] for k in keys], names=keys)
    fallback = unique.set_index(keys)['v'].reindex(wanted).map(format_id)
    fallback = fallback.mask(fallback.isin(['', '.']))
    if not fallback.notna().any():
        return result

    filled = clusters.array.copy()
    filled[missing] = fallback.array
    out = result.copy(deep=False)
    out.index = pd.MultiIndex.from_arrays(
        [filled if k == 'v' else result.index.get_level_values(k) for k in result.index.names],
        names=result.index.names)
    return out


@contextmanager
def _label_selection(method_name: str | None, labels: dict | None):
    """Scope a mapping-site label selection to one top-level table request."""
    if not labels:
        yield
        return
    token = _LABEL_SELECTION.set((method_name, dict(labels)))
    try:
        yield
    finally:
        _LABEL_SELECTION.reset(token)


@contextmanager
def _asset_view(owner, aggregate: bool):
    """Scope the Value requirement to this Country's asset read."""
    token = _AGGREGATE_ASSETS.set(owner if aggregate else None)
    try:
        yield
    finally:
        _AGGREGATE_ASSETS.reset(token)


# ---------------------------------------------------------------------------
# GH #1487: which waves the read-time audits of ONE table describe.
#
# A kg-using food request for a subset of waves reads `food_acquired` for every
# wave, because the kg factors are estimated from all of them, and serves the
# subset.  The frame the caller receives holds the subset, so `_finalize_result`
# audits that table on the subset: a 2019-20 request is not told (or, under a
# strict lever, failed) about a 2008-09 defect, and a one-wave request does not
# report `v` crossing a wave boundary.  Out of band for the reason given above
# for `_LABEL_SELECTION`, and keyed on the table for the same re-entry reason.
# ---------------------------------------------------------------------------
_READ_AUDIT_WAVES: ContextVar = ContextVar("lsms_read_audit_waves", default=None)

#: The ``units=`` values of the derived food tables that read the kg ladder,
#: ``None`` being each table's default.  A subset request in these modes is
#: estimated from all waves (GH #1487); every other mode stays on the waves
#: requested, because nothing in it reads another wave.
_KG_FACTOR_MODES = {
    'food_quantities': frozenset({None, 'kgs', 'iu'}),
    'food_prices': frozenset({None, 'kgvalue', 'kgprice'}),
}


@contextmanager
def _read_audit_waves(method_name: str, waves: list[str]):
    """Scope the read-time audits of *method_name* to *waves*."""
    token = _READ_AUDIT_WAVES.set((method_name, list(waves)))
    try:
        yield
    finally:
        _READ_AUDIT_WAVES.reset(token)


_CONVERSION_DATE_LOOKUP = ContextVar("lsms_conversion_date_lookup", default=None)
_CONVERSION_DATE_REBUILD = ContextVar("lsms_conversion_date_rebuild", default=None)


@contextmanager
def _conversion_date_lookup(country):
    """Tie one auxiliary Date selection to its Country, including on a miss."""
    token = _CONVERSION_DATE_LOOKUP.set(country)
    rebuild_token = _CONVERSION_DATE_REBUILD.set(None)
    try:
        yield
        rebuild = _CONVERSION_DATE_REBUILD.get()
        if rebuild is not None:
            # A real answer completes this lookup even when it intentionally
            # kept an unrelated Country incumbent. Only mark our own attempt;
            # an exception or a later attempt keeps its own diagnostic state.
            rebuild.completed = True
    finally:
        _CONVERSION_DATE_REBUILD.reset(rebuild_token)
        _CONVERSION_DATE_LOOKUP.reset(token)


def _split_labels_arg(labels) -> tuple:
    """Split the public ``labels=`` argument into its two faces.

    Returns ``(j_labels, mapping_labels)``:

    * ``j_labels`` -- the scalar handed to :meth:`Country._relabel_j`.
      ``'Preferred'`` / ``None`` mean "no relabel".
    * ``mapping_labels`` -- ``{target: variant}`` for the mapping-site
      selection, or ``None``.

    A **scalar** ``labels=`` keeps its historical meaning exactly: it targets
    the ``j`` index level and nothing else, even on a table that also has a
    mapped column.  A **dict** names its targets explicitly; the key ``'j'``
    is routed to ``_relabel_j`` so that ``labels={'j': 'Aggregate'}`` is
    identical to ``labels='Aggregate'`` and there is one mechanism per face.
    """
    if labels is None or isinstance(labels, str):
        return labels, None
    if isinstance(labels, dict):
        d = {str(k): v for k, v in labels.items()}
        j = d.pop('j', 'Preferred')
        bad = [k for k, v in list(d.items()) + [('j', j)]
               if not isinstance(v, str)]
        if bad:
            raise TypeError(
                f"labels= dict values must be strings (the label variant); "
                f"non-string value for {bad!r}")
        return j, (d or None)
    raise TypeError(
        f"labels= must be a str (the 'j' label variant) or a "
        f"{{target: variant}} dict; got {type(labels).__name__}")


#: Cells of a label column that name no label (maintainer ruling, 2026-12-23).
#: Mali's wave columns hold ``x`` where an item occurs in that wave and
#: ``---`` where it does not.  The org reader already turns ``---`` into NaN;
#: it is listed for a table built some other way.  Case-sensitive.
_MISSING_LABEL_MARKERS = frozenset({'x', '---'})


def _is_missing_label(value) -> bool:
    """True when a label cell names no label: NA, blank, or a marker."""
    if not isinstance(value, str) and pd.isna(value):
        return True
    text = str(value).strip()
    return text == '' or text in _MISSING_LABEL_MARKERS


def _keep_preferred_where_label_missing(df: pd.DataFrame, preferred: pd.DataFrame,
                                        labels: dict | None) -> pd.DataFrame:
    """Serve the Preferred Label where a ``labels={target: variant}`` cell is missing.

    *df* is the mapper's output under *labels*; *preferred* is its output for
    the same input under the Preferred Label.  Both come from one input by
    elementwise maps, so their rows line up.  Where the selected variant gave a
    marker (``x`` / ``---``, maintainer ruling 2026-12-23) or a null, the
    Preferred value is served instead: the mapper keeps null targets, so a
    ``---`` cell would otherwise serve NaN.  Any other null target is repaired
    too: a blank numeric cell (Niger's ``u`` ``Code``) and a key the global
    table adds to a merged one (Tanzania's ``Kg`` under its wave columns); a
    blank read as ``''`` is served as ``''``.  Here, after the mapper, because
    the mapper is in the EHCVM build closure (GH #1454) and this is read-path
    only.
    """
    wanted = {str(k).lower() for k, v in (labels or {}).items()
              if isinstance(v, str) and v.removesuffix(' Label') != 'Preferred'}
    if not wanted:
        return df

    def missing(values) -> np.ndarray:
        values = pd.Series(np.asarray(values, dtype=object))
        text = values.where(values.isna(), values.astype(str).str.strip())
        return (values.isna() | text.isin(_MISSING_LABEL_MARKERS)).to_numpy(dtype=bool)

    for col in df.columns:
        if str(col).lower() in wanted and col in preferred.columns:
            mask = missing(df[col])
            if mask.any():
                # Positional: a relabelled index level makes the indexes differ.
                df[col] = df[col].mask(mask, preferred[col].array)
    if isinstance(df.index, pd.MultiIndex):
        levels = [n for n in df.index.names
                  if n is not None and str(n).lower() in wanted]
        arrays = []
        changed = False
        for k, name in enumerate(df.index.names):
            values = df.index.get_level_values(k)
            if name in levels:
                mask = missing(values)
                if mask.any():
                    fallback = preferred.index.get_level_values(k)
                    if mask.all():
                        values = fallback
                    else:
                        merged = np.where(mask, np.asarray(fallback, dtype=object),
                                          np.asarray(values, dtype=object))
                        # Keep the level's dtype when both views share it, as
                        # the unrepaired level had it (a 'string' u stays one).
                        same = values.dtype == fallback.dtype
                        values = pd.Index(merged, name=name,
                                          dtype=values.dtype if same else None)
                    changed = True
            arrays.append(values)
        if changed:
            df = df.set_axis(pd.MultiIndex.from_arrays(arrays, names=df.index.names), axis=0)
    return df


def _preserve_mali_s05_variety(df: pd.DataFrame) -> pd.DataFrame:
    """Keep distinct Mali 2018-19 products in a non-Preferred j view (#1226).

    Ledger 1226 section 4: the product code discriminates the whole optional
    item group, not just rows with otherwise-identical observation keys.
    Only replace variety, by position. In particular obs is the recorded
    quote-slot coordinate and cannot be used to repair the collision.
    """
    index = df.index
    s05 = index.get_level_values('t').isin(['2018-19'])
    if not s05.any():
        return df

    rows = np.flatnonzero(s05)
    j = pd.Series(index.get_level_values('j')[rows])
    variety = pd.Series(index.get_level_values('variety')[rows], dtype='string')
    if 'SourceProductCode' in df:
        provenance = df['SourceProductCode'].iloc[rows].reset_index(drop=True).astype('string')
    else:
        provenance = pd.Series(pd.NA, index=variety.index, dtype='string')

    # Old s05 files have no provenance column but always use the native code
    # as variety. A new sentinel with no provenance cannot identify a product.
    product = provenance.fillna(variety)
    disagrees = provenance.notna() & variety.ne('unknown_variety') & variety.ne(product)
    if (j.isna().any() or not product.str.fullmatch(r'-?[0-9]+', na=False).all()
            or variety.isna().any() or disagrees.any()):
        raise ValueError('Mali 2018-19 community_prices: invalid native product provenance')

    multiple = product.groupby(j, sort=False).transform('nunique').gt(1)
    changed = multiple & variety.ne(product)
    if changed.any():
        var_pos = index.names.index('variety')
        labels = index.levels[var_pos]
        replacements = pd.Index(product[changed])
        if isinstance(labels, pd.CategoricalIndex):
            # A restored index can carry only the Preferred sentinel as a
            # category. Casting before extending would turn new codes into NA.
            categories = replacements[~replacements.isin(labels.categories)].unique()
            labels = labels.add_categories(categories)
        added = replacements[~replacements.isin(labels)].unique()
        labels = labels.append(pd.Index(added, dtype=labels.dtype))
        positions = labels.get_indexer(replacements)
        if (positions < 0).any():
            raise ValueError('Mali 2018-19 community_prices: unrepresentable product varieties')
        codes = np.asarray(index.codes[var_pos], dtype=np.intp).copy()
        codes[rows[changed.to_numpy(dtype=bool)]] = positions
        index = index.set_levels(labels, level='variety').set_codes(codes, level='variety')
    if not index[s05].is_unique:
        raise ValueError('Mali 2018-19 community_prices: duplicate optional observation keys')
    if index is df.index:
        return df
    result = df.copy(deep=False)
    result.index = index
    return result


def _check_table_kwargs(name, *, labels='Preferred', age_cuts=None, units=None,
                        basis=None, valuation=None, period=None,
                        volume_as_mass=True, metrology=None, allow_inferred=True,
                        shipped_factors=None, holdout=None, harmonised=False, view=None) -> dict:
    """Refuse a kwarg table *name* does not take, or an invalid value of one.

    The country-INDEPENDENT half of a generated table method's argument
    checks (``Country.__getattr__``): each refusal here depends only on the
    table name and the values passed, never on which country is asked, and
    fires before anything is read.

    Returns the kwargs as they are to be passed on, ``{parameter: value}``
    for every parameter.  They are the values given, except that ``holdout=``
    comes back read into sets of household ids, and that a ONE-SHOT
    iterator given as ``valuation=`` or ``age_cuts=`` comes back as a tuple:
    the ``valuation=`` check below reads it, and so does every country
    ``Feature`` forwards it to, so a generator passed through untouched would
    arrive spent (empty) everywhere after its first read.  A re-iterable
    value (str, list, tuple) is returned unchanged.  Callers must use the
    returned values, not the ones they passed.

    One rule, two front doors (GH #1911).  The generated method calls it
    first.  :class:`~lsms_library.feature.Feature` calls it ONCE, before its
    country loop, with the kwargs it would forward, so a request no country
    can honour raises there with this exception and message instead of
    becoming N "Failed to load" warnings and an empty frame (a caller error
    read as absence, GH #1546).  Its parameters are exactly the names Feature
    checks, so add a new table-gated kwarg HERE, with the method's default.

    Per-country checks stay in the method: the ``period=`` handoff claim,
    ``currency=`` / ``numeraire=`` (``is_monetary_table(name, country)``) and
    ``waves=``. Units and age breakpoints share their validation with the
    transformations, so direct use and both table entry points agree.

    The checks run in the order the method has always applied them, so the
    error named when several kwargs are wrong is unchanged.
    """
    from collections.abc import Iterator
    if isinstance(valuation, Iterator):
        valuation = tuple(valuation)
    if isinstance(age_cuts, Iterator):
        age_cuts = tuple(age_cuts)
    _split_labels_arg(labels)
    if name == 'crop_expenditures':
        # GH #2395: metrology= gives prices or unit sizes there, so units='iu'
        # is not its condition as it is for food.
        from .crop_expenditures import check_request
        view = check_request(view=view, labels=labels, units=units,
                             metrology=metrology, holdout=holdout,
                             allow_inferred=allow_inferred)
    elif view is not None:
        raise TypeError(
            f"{name}() got an unexpected keyword argument 'view'; "
            "only 'crop_expenditures' accepts it."
        )
    if age_cuts is not None:
        if name not in Country._ROSTER_DERIVED:
            raise TypeError(
                f"{name}() got an unexpected keyword argument 'age_cuts'; "
                "only roster-derived tables (e.g. household_characteristics) "
                "accept age_cuts."
            )
        from .transformations import _age_breakpoints
        _age_breakpoints(age_cuts)
    if units == 'iu' and name in {'food_acquired', 'food_quantities'}:
        from .metrology._food import check_food_request
        check_food_request(metrology, allow_inferred, labels, period)
    elif units is not None and name != 'crop_expenditures':
        if name not in {'food_prices', 'food_quantities'}:
            raise TypeError(
                f"{name}() got an unexpected keyword argument 'units'; "
                "only 'food_prices' and 'food_quantities' accept units. "
                "For international units use food_acquired or food_quantities "
                "with units='iu'."
            )
        from .transformations import _check_derived_food_units
        _check_derived_food_units(name, units)
    if (units != 'iu' and name != 'crop_expenditures'
            and (metrology is not None or allow_inferred is not True)):
        raise TypeError("metrology and allow_inferred require units='iu'")
    if basis is not None:
        if name != 'food_expenditures':
            raise TypeError(
                f"{name}() got an unexpected keyword argument 'basis'; "
                "only 'food_expenditures' accepts basis."
            )
        # Validate early: the derive path's broad except would otherwise
        # swallow the transform's ValueError and surface a confusing "could
        # not materialize" instead (#575).
        if basis not in {'purchased', 'total'}:
            raise ValueError(
                f"food_expenditures() basis= must be 'purchased' or "
                f"'total'; got {basis!r}"
            )
    if valuation is not None and name == 'crop_disposition':
        # GH #2015 stage 2 (ruling Q1 (a)): the opt-in read-time valuation of
        # the use rows.  Its own vocabulary, validated here, before any read.
        from .crop_valuation import check_valuation
        check_valuation(valuation)
    elif valuation is not None:
        if name != 'food_expenditures':
            raise TypeError(
                f"{name}() got an unexpected keyword argument "
                "'valuation'; only 'food_expenditures' and 'crop_disposition' "
                "accept it."
            )
        # Validated EARLY for the same reason basis= is (#575).
        from .transformations import (_normalize_valuation_arg,
                                      _valuation_basis_refusal)
        rungs = _normalize_valuation_arg(valuation)
        # GH #2147: the rule is per rung.  A non-purchase rung values rows
        # basis='purchased' drops; a purchase-gap rung values purchased rows,
        # which both bases keep.
        refused = _valuation_basis_refusal(rungs, basis)
        if refused and len(refused) == len(rungs):
            raise ValueError(
                f"food_expenditures() valuation={valuation!r} "
                "requires an explicit basis='total'; the default "
                "basis='purchased' drops the very rows valuation= "
                "exists to value, so it would silently do nothing."
            )
        if refused:
            raise ValueError(
                f"food_expenditures() valuation={valuation!r}: the "
                f"rung(s) {refused} value non-purchased rows and require "
                "an explicit basis='total'; under the default "
                "basis='purchased' they would silently do nothing.  "
                f"{[r for r in rungs if r not in refused]} value purchased "
                "rows and run under either basis: name them alone, or "
                "pass basis='total'."
            )
    if shipped_factors is not None:
        # GH #2015 stage 2, ruling Q8-1 (2026-12-22): a factor table the
        # CALLER passes, as harvest_kg(shipped_factors=) takes it; never a
        # default.  It gives kilograms to the valued use rows only.
        if name != 'crop_disposition':
            raise TypeError(
                f"{name}() got an unexpected keyword argument "
                "'shipped_factors'; only 'crop_disposition' accepts it, with "
                "valuation=.  For crop_production's kilograms pass it to "
                "transformations.harvest_kg(shipped_factors=)."
            )
        from .crop_valuation import check_shipped_factors
        check_shipped_factors(shipped_factors, valuation)
    if holdout is not None:
        # GH #2289: households whose sales price nothing.  Read once here, so
        # a one-shot iterator is not spent by the first country.
        if name not in {'crop_disposition', 'crop_expenditures'}:
            raise TypeError(
                f"{name}() got an unexpected keyword argument 'holdout'; only "
                "'crop_disposition' accepts it, with valuation=, and "
                "'crop_expenditures'.  For a "
                "Metrology fit pass it to Metrology.capeau_dercon_sales()."
            )
        from .crop_valuation import read_holdout
        holdout = read_holdout(holdout, valuation, table=name)
    if period is not None:
        # GH #851 Phase II.  food_prices gets its own sentence (a price is
        # not a flow); the message lives in recall.py.
        from .recall import PERIOD_TABLES, period_days, period_refusal
        if name not in PERIOD_TABLES:
            raise TypeError(period_refusal(name))
        period_days(period)
    if (volume_as_mass is not True
            and name not in {'food_prices', 'food_quantities'}):
        raise TypeError(
            f"{name}() got an unexpected keyword argument 'volume_as_mass'; "
            "only 'food_prices' and 'food_quantities' accept it."
        )
    if harmonised is not False and harmonised is not None:
        # GH #2212: the read-time harmonised household total (consumption.harmonise).
        if name != 'consumption':
            raise TypeError(
                f"{name}() got an unexpected keyword argument 'harmonised'; "
                "only 'consumption' accepts it."
            )
        if harmonised is not True:
            raise ValueError(
                f"consumption() harmonised= must be True or False; got {harmonised!r}")
    return dict(labels=labels, age_cuts=age_cuts, units=units, basis=basis,
                valuation=valuation, period=period, metrology=metrology,
                allow_inferred=allow_inferred,
                volume_as_mass=volume_as_mass, shipped_factors=shipped_factors,
                holdout=holdout, harmonised=harmonised, view=view)


def _label_targets_missing(df, labels: dict | None) -> list:
    """Keys of a ``labels=`` dict that name nothing in *df*.

    Matching is case-insensitive, mirroring the categorical-mapping
    auto-dispatch, and covers both columns and index levels.
    """
    if not labels or not isinstance(df, pd.DataFrame):
        return []
    present = {str(c).lower() for c in df.columns}
    names = (list(df.index.names) if isinstance(df.index, pd.MultiIndex)
             else [df.index.name])
    present |= {str(n).lower() for n in names if n is not None}
    return [k for k in labels if str(k).lower() not in present]


def _assert_label_targets_present(df, labels: dict | None, *,
                                  country: str, table: str) -> None:
    """Raise :class:`LabelUnavailableError` for a ``labels=`` target *df* lacks.

    A country simply not having the column is **missing curation**, which is
    exactly what :class:`~lsms_library.feature.Feature` was built to degrade
    over — and it is indistinguishable, to the caller, from a country that has
    the column but not the requested label variant, which already degrades.
    So both take the same path: drop the country, one aggregated warning,
    ``df.attrs['labels_unavailable']``.

    This is not a defect being swallowed.  ``Rural`` is *deliberately* not
    ``required`` on ``sample`` — "many countries' sample table carries only
    (v, weight, strata) and has no urban/rural indicator at all"
    (``lsms_library/data_info.yml``) — so its absence is a documented, normal
    state of the corpus, not a broken build.  A column that genuinely IS
    declared required going missing is the business of the required-column
    guards (``Country._assert_built_required_columns``, the ``grab_data``
    dropped-sub-df guard), which fire on the build path and say so loudly;
    it is not ``labels=``'s job to re-report it.

    What stays loud is the **malformed** table: it exists, but has no
    ``Preferred Label`` or no key column left.  That is a defect in curated
    config, not an absence, and it raises a plain ``KeyError`` from
    :meth:`Country._apply_categorical_mappings`.  That is the distinction that
    matters, and it is unchanged.

    Deliberately NOT mirrored onto :meth:`Country._relabel_j`'s "result has no
    ``'j'`` index level" — see the note there for why the two genuinely differ.
    """
    missing = _label_targets_missing(df, labels)
    if missing:
        raise LabelUnavailableError(
            f"Cannot apply labels={ {k: labels[k] for k in missing} !r} to "
            f"{country}/{table}: the result has no such column or index level "
            f"(has: {sorted(map(str, df.columns))} + index "
            f"{[n for n in (df.index.names or []) if n is not None]})")


def _augment_numeric_code_keys(rdict: dict) -> dict:
    """Add int/float-string variants of integer-valued keys to a replace dict.

    A categorical_mapping keyed on numeric codes (e.g. ``Code`` = 1, 2, 3)
    won't match index data that arrives as float-strings (``'1.0'``) — the
    "format_id applied to idxvars but not myvars" gotcha that leaks raw unit
    codes into ``food_acquired``'s ``u`` level (GH #223 Layer 2).  For every
    key whose value is an integer (whether ``1``, ``'1'``, or ``'1.0'``),
    register the ``'1'`` and ``'1.0'`` string variants pointing at the same
    Preferred Label.  Purely additive — the original keys win on collision,
    and non-numeric labels (``'Tas'``) are left untouched.
    """
    extra: dict = {}
    for k, v in rdict.items():
        ks = str(k).strip()
        try:
            f = float(ks)
        except (TypeError, ValueError):
            continue
        if not np.isfinite(f) or f != int(f):
            continue  # nonfinite or genuine non-integer; not a unit code
        i = int(f)
        for variant in (str(i), f"{i}.0"):
            extra.setdefault(variant, v)
    if not extra:
        return rdict
    # Original keys take precedence over synthesized variants.
    return {**extra, **rdict}


# Categorical tables whose global (lsms_library/categorical_mapping/) and
# per-country versions are merged ROW-additively rather than full-override
# (GH #223 Layer 2 / DESIGN_u_consolidation).  For these, a country inherits
# the global rows (e.g. universal metric units in a global u.org) and only
# needs to declare its country-specific rows; a country row wins on a
# source-label key collision.  Every other table keeps the historical
# full-table override.  Keep this allow-list small and explicit.
#
# ``harmonize_assets`` (GH #168): the asset conceptual space is small and
# largely universal ("a bicycle is a bicycle"), so a global
# categorical_mapping/harmonize_assets.org carries the shared vocabulary and a
# country need only declare its country-specific raw labels (numeric codes,
# French/Portuguese spellings, per-wave typos) as overrides on top of the
# global base -- inherit-and-override, not re-list-everything.
#
# ``harmonize_education`` (GH #171): a global ordinal-level vocabulary
# (categorical_mapping/harmonize_education.org) is the shared base; per-country
# tables add only their country-specific attainment labels (English grade
# names, French/Portuguese levels, numeric grade codes) as overrides on top.
#
# CROSS-REFERENCE (GH #953).  This is the *read-time* half of categorical
# inheritance.  The other half is the *build-time* cascade,
# ``local_tools.get_categorical_mapping(fn, tablename, dirs)``, whose
# docstring carries the canonical statement of the whole model.  The two run
# at different times over different layouts and agree on direction (local
# beats global) but not on granularity:
#
#   cascade  -- first hit wins, so override is whole-table; fall-through is
#               per table.  The cross-country level is appended LAST
#               automatically (``local_tools.global_categorical_level``).
#   merge    -- ``Country.categorical_mapping`` loads the cross-country level
#               and merges the country level over it, whole-table by default;
#               the names below are the exception, merged per ROW.
#
# Both read a LEVEL the same way (``local_tools.categorical_mapping_files``):
# ``<level>/categorical_mapping.org`` and/or ``<level>/categorical_mapping/*.org``
# are two spellings of one level, and a table declared twice in one level
# raises ``CategoricalMappingConflictError``.
#
# So the allow-list does NOT decide whether a global table is inherited (every
# ``#+name:`` table in that directory is); it decides only the merge rule.
_ADDITIVE_CATEGORICAL_TABLES = frozenset({'u', 'u_kg', 'harmonize_assets', 'harmonize_education'})

# GH #1710: the approved warning scope, not a claim about other countries.
_ASSET_LABEL_COLLISION_COUNTRIES = frozenset({'Burkina_Faso', 'Mali', 'Niger', 'Uganda'})


class AssetLabelCollisionWarning(UserWarning):
    """Preferred asset labels give distinct item keys the same served index key.

    This is a read-time diagnostic, not a grain reduction or a cache audit.
    """


def _asset_label_collision_counts(index: pd.MultiIndex, before: np.ndarray,
                                  preferred: np.ndarray) -> tuple[int, int]:
    """Count affected final keys and rows using positional item-code snapshots."""
    names = index.names
    canonical = _canonical_index_levels().get('assets')
    if (not canonical or not set(canonical).issubset(names)
            or None in names or len(set(names)) != len(names) or index.is_unique):
        return 0, 0
    eligible = index.duplicated(keep=False) & (before >= 0) & (preferred >= 0)
    # A missing key cannot establish row identity. Include any extra index
    # levels that really survived, rather than pooling across those levels.
    for codes in index.codes:
        eligible &= codes >= 0
    if not eligible.any():
        return 0, 0
    keys = index[eligible]
    # Require a shared label at the rename itself, not merely a duplicate
    # produced by some later spelling rule. No payload participates.
    groupers = [*keys.codes, preferred[eligible]]
    distinct = pd.Series(before[eligible]).groupby(groupers, sort=False).transform('nunique')
    colliding = keys[distinct.to_numpy() > 1]
    return len(colliding.unique()), len(colliding)


def _categorical_key_column(table: "pd.DataFrame", idxvars: str | None = None,
                            *, exclude=()) -> str | None:
    """The KEY column of a categorical table -- the one resolver (GH #928).

    Every read-time caller that turns a categorical table into a
    ``key -> label`` lookup asks this function which column is the key: the
    global/country row merge (:func:`_row_union_categorical`),
    :meth:`Country._unit_kg_factors`, the auto-apply-by-name in
    :meth:`Country._apply_categorical_mappings`, the ``cluster_features``
    market-label normalisation in :meth:`Country._market_lookup`, and the
    ``harmonize_<method>`` hook in :meth:`Country._finalize_result`.  Before
    #928 the last three each re-derived it inline.

    Resolution, first rung that answers wins:

    1. ``idxvars`` -- an explicit caller choice (the house spelling, as in
       ``get_categorical_mapping`` / ``code_label_map``).
    2. the table's ``#+key:`` declaration, which ``all_dfs_from_orgfile``
       records as ``table.attrs[CATEGORICAL_KEY_ATTR]``.
    3. the first column that is neither reserved
       (:data:`~lsms_library.local_tools.CATEGORICAL_RESERVED_COLUMNS`:
       ``Preferred Label``, ``Status``, ``Notes``) nor in *exclude* -- the
       historical positional rule, so an undeclared table keys exactly as it
       always did, and adding a ``Status`` or ``Notes`` column re-keys
       nothing.

    *exclude* names the caller's VALUE column when it is not ``Preferred
    Label`` (a ``labels=`` target), so a table cannot key on its own target.
    A rung-1/2 answer that is in *exclude* returns ``None`` -- the caller's
    "no key column" path -- never a silent fall to the positional rule.  A
    declared or explicit key that is not a column of *table* raises
    ``KeyError``: the table is malformed, which is loud by design.
    """
    excluded = set(exclude)
    for chosen in (idxvars, table.attrs.get(CATEGORICAL_KEY_ATTR)):
        if chosen is None:
            continue
        if chosen not in table.columns:
            raise KeyError(
                f"categorical key {chosen!r} is not a column of the table "
                f"(columns: {list(table.columns)})")
        return None if chosen in excluded else chosen
    cols = [c for c in table.columns
            if c not in CATEGORICAL_RESERVED_COLUMNS and c not in excluded]
    return cols[0] if cols else None


class CategoricalKeyMismatchWarning(UserWarning):
    """A ``#+key:`` declaration cut a country table off from its global rows.

    Raised by :func:`_row_union_categorical` when an additive-merge table's
    country and cross-country key columns differ AND either side declares its
    key, so the merge falls back to the country table wholesale and serves
    none of the global rows (GH #928, red team r1 F2).  An UNDECLARED mismatch
    stays silent: it is the pre-existing positional behaviour (#832 -- Malawi,
    Mali, Nigeria and Uganda ``u`` today), and a declaration is the point at
    which someone has made a statement the merge then silently overrides.
    """


def _row_union_categorical(global_t: "pd.DataFrame",
                           country_t: "pd.DataFrame", *,
                           name: str | None = None,
                           country: str | None = None) -> "pd.DataFrame":
    """Row-union a global and a country categorical table; country row wins.

    Identity is the key column of each side, as :func:`_categorical_key_column`
    resolves it (a ``#+key:`` declaration, else the first non-reserved
    column).  Country rows override global rows with the same key; new
    country keys are added; global keys absent from the country table are
    kept.  Columns are outer-unioned (e.g. per-wave columns), with country
    values winning on overlap.  Falls back to the country table wholesale
    when the two key columns don't agree (can't align) -- and, when either
    side DECLARES its key, says so with :class:`CategoricalKeyMismatchWarning`
    naming *name*, both keys and the global rows not inherited.
    """
    gk = _categorical_key_column(global_t)
    ck = _categorical_key_column(country_t)
    if gk is None or ck is None or gk != ck:
        declared = [side for side, t in (("country", country_t),
                                         ("cross-country", global_t))
                    if CATEGORICAL_KEY_ATTR in t.attrs]
        if declared:
            where = f" on {country!r}" if country else ""
            warnings.warn(
                f"categorical table {name or '?'!r}{where}: the country table "
                f"keys on {ck!r} but the cross-country table keys on {gk!r} "
                f"(#+key: declared on the {' and '.join(declared)} side), so "
                f"the additive merge cannot align rows and serves the country "
                f"table wholesale -- {len(global_t)} cross-country row(s) are "
                f"NOT inherited.  Key both sides on the same column to inherit "
                f"them (GH #928).",
                CategoricalKeyMismatchWarning, stacklevel=2)
        return country_t
    # country first + keep='first' => country rows win on key collision;
    # concat outer-joins columns (NaN-filled), so wave columns survive.
    combined = pd.concat([country_t, global_t], ignore_index=True, sort=False)
    combined = combined.drop_duplicates(subset=[ck], keep="first")
    combined = combined.reset_index(drop=True)
    # concat keeps attrs only when both inputs agree, so a declaration on one
    # side is dropped here; re-attach it, or the merged table would fall back
    # to the positional rule and could re-key.
    if (CATEGORICAL_KEY_ATTR in global_t.attrs
            or CATEGORICAL_KEY_ATTR in country_t.attrs):
        combined.attrs[CATEGORICAL_KEY_ATTR] = ck
    return combined


def _strip_string_values(s: pd.Series) -> pd.Series:
    """Strip whitespace from the STRING values of *s*; leave every other value
    untouched (GH #694).

    ``Series.str.strip()`` on an ``object`` column is not a no-op for the
    non-string entries: the ``.str`` accessor returns NaN for any element that
    is not a string, so a column that merely shares its name with a
    categorical-mapping table -- a mixed object column such as ``Rural``
    holding ``0``/``1`` beside labels, or an object-dtype ``Region`` code --
    had every non-string value NULLED before ``.replace`` ever ran.  Whitespace-padded labels still need the strip so they match the
    mapping's keys, so strip only where the value is a ``str``.

    String and categorical dtypes already hold only strings (or NA); they keep
    the vectorised path, exactly as before (``.str.strip()`` returns a string
    Series for a string dtype and an object Series for a categorical).
    """
    if s.dtype == object:
        return s.map(lambda v: v.strip() if isinstance(v, str) else v)
    if hasattr(s, "str"):
        return s.str.strip()
    return s


def _no_such_country_message(country_name: str) -> str:
    """The ``ValueError`` text for a name that is not a country directory
    entry under ``countries_root()`` -- no such directory, or a path that is
    not a single non-hidden entry (``'Uganda/2019-20'``, ``'.dvc'``) (GH #915).
    An entry that exists but lacks ``_/data_scheme.yml`` raises
    :class:`~lsms_library.errors.UnregisteredCountryError` instead.

    Names the near misses from the REGISTERED list (``catalog._country_dirs``,
    the same list ``lsms_library.countries()`` returns), matched
    case-insensitively so ``'ghanalss'`` offers ``'GhanaLSS'`` and ``'Ghana'``
    offers both ``'GhanaLSS'`` and ``'GhanaSPS'``.  Before this the constructor
    only *warned* -- once per call site, under Python's default filter -- and
    the failure surfaced later as a ``FileNotFoundError`` naming an install
    path the user never chose.
    """
    import difflib
    from .catalog import _country_dirs   # lazy: catalog imports from here
    registered = list(_country_dirs())
    by_lower = {}
    for n in registered:
        by_lower.setdefault(n.lower(), n)
    # str(): a non-str name (a Path) is refused too, as ValueError (GH #915).
    close_lower = difflib.get_close_matches(str(country_name).lower(),
                                            list(by_lower), n=3, cutoff=0.6)
    close = [by_lower[c] for c in close_lower]
    msg = f"No such country {country_name!r}."
    if close:
        msg += f" Did you mean {' or '.join(map(repr, close))}?"
    msg += (f" {len(registered)} are available; "
            f"see lsms_library.countries().")
    return msg


def _merge_categorical_tables(global_maps: dict, country_maps: dict, *,
                              country: str | None = None) -> dict:
    """Merge global and per-country categorical tables.

    Default is full-table override (country replaces global by name).  For
    names in :data:`_ADDITIVE_CATEGORICAL_TABLES`, the two are row-unioned
    (see :func:`_row_union_categorical`) when both exist, so the country
    inherits global rows and overrides only the keys it redeclares.
    *country* only names the country in a key-mismatch warning.
    """
    merged = dict(global_maps)
    for name, ctab in country_maps.items():
        if name in _ADDITIVE_CATEGORICAL_TABLES and name in merged:
            merged[name] = _row_union_categorical(merged[name], ctab,
                                                  name=name, country=country)
        else:
            merged[name] = ctab
    return merged


def _no_kg_factor_hash_parts(cdir: Path) -> list[str]:
    """Hash part for ``_/no_kg_factor.yml`` (GH #2089), ``[]`` without one.

    ``Country._no_kg_factor_cells`` reads the file at query time, so a
    country script that builds from the Country food API (Uganda
    ``nutrition``) bakes the declaration into its parquet.  Hashed into every
    table of a country that has the file, like ``data_scheme.yml``: a
    harmless over-invalidation of its other tables.  Absent file, no part, so
    no other country's hash moves.
    """
    path = Path(cdir) / "no_kg_factor.yml"
    if not path.is_file():
        return []
    return ["cnokg=" + (cached_file_hash(path) or "none")]


def _categorical_dir_hash_parts(prefix: str, level: Path) -> list[str]:
    """Hash parts for ``<level>/categorical_mapping/*.org`` (GH #953).

    The directory spelling of a categorical-mapping level is as much a build
    input as ``categorical_mapping.org``, but every hash site globs
    ``level.glob("*.org")``, which does not descend -- so an edit in the
    directory would invalidate nothing (the #808/#866 disease).  Returns
    ``[]`` when the directory is absent: adding this to a hash site moves no
    existing hash.
    """
    d = Path(level) / CATEGORICAL_MAPPING_DIR
    if not d.is_dir():
        return []
    return [f"{prefix}:{CATEGORICAL_MAPPING_DIR}/{org.name}=" + (cached_file_hash(org) or "none")
            for org in sorted(d.glob("*.org"))
            if org.is_file() and org.name not in _ORG_HASH_SKIP]


class DeprecatedFeatureError(AttributeError):
    """Raised when a removed or deprecated table method is called on Country.

    Subclasses AttributeError so that hasattr()-based probes and generic
    try/except AttributeError patterns degrade gracefully; callers who need
    migration guidance get the full message in the exception's args.
    """


@contextmanager
def _working_directory(path: Path):
    """Temporarily switch the process working directory."""
    previous = Path.cwd()
    os.chdir(path)
    try:
        yield
    finally:
        os.chdir(previous)


@contextmanager
def _redirect_stdout_to_stderr():
    """Silence DVC's stdout chatter by redirecting it to stderr."""
    with redirect_stdout(stderr):
        yield


def _slugify(value: str) -> str:
    return value.lower().replace(" ", "_").replace("-", "_")


@dataclass(frozen=True)
class StageInfo:
    """Pointer to a single materialize stage in a country's ``dvc.yaml``.

    Collected by :func:`_load_materialize_stage_map` from every
    ``dvc.yaml`` under the countries directory. Drives the legacy stage
    layer used by the 7 stage-layer countries (Uganda, Senegal, Malawi,
    Togo, Kazakhstan, Serbia, GhanaLSS); retires with v0.8.0.

    Attributes
    ----------
    stage_key : str
        Unique key within the ``materialize.foreach`` block.
    stage_ref : str
        Fully qualified stage reference
        (``{yaml_rel}:materialize@{stage_key}``) usable with
        ``dvc repro``.
    country, wave, table : str | None
        Identifiers extracted from the stage's parameters.
    fmt : str
        Output format, usually ``parquet``.
    output_path : Path
        Resolved absolute path where the stage writes its output.
    """
    stage_key: str
    stage_ref: str
    country: str
    wave: str | None
    table: str
    fmt: str
    output_path: Path
    lexical_output_path: Path | None = None


@lru_cache(maxsize=4)
def _load_materialize_stage_map(dvc_root: str) -> dict[tuple[str, str | None, str], StageInfo]:
    return _read_materialize_stage_map(dvc_root)


def _read_materialize_stage_map(dvc_root: str) -> dict[tuple[str, str | None, str], StageInfo]:
    """
    Load mapping from (country, wave, table) to StageInfo based on available dvc.yaml materialize foreach entries.
    """
    root_path = Path(dvc_root).resolve()
    yaml_paths: set[Path] = set()

    root_yaml = root_path / "dvc.yaml"
    if root_yaml.exists():
        yaml_paths.add(root_yaml.resolve())

    for path in root_path.glob("**/dvc.yaml"):
        if ".dvc" in path.parts:
            continue
        yaml_paths.add(path.resolve())

    stage_map: dict[tuple[str, str | None, str], StageInfo] = {}

    for yaml_path in sorted(yaml_paths):
        if not yaml_path.is_file():
            continue
        with open(yaml_path, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f) or {}

        stages = data.get("stages", {})
        materialize = stages.get("materialize", {})
        foreach = materialize.get("foreach", {})
        do_section = materialize.get("do", {})
        outs = do_section.get("outs", [])
        if not outs:
            continue
        out_entry = outs[0]
        if isinstance(out_entry, dict):
            out_template = out_entry.get("path")
            if "path" not in out_entry and len(out_entry) == 1:
                # DVC's ordinary detailed form is {template: {cache: false}}.
                # Extract identity only; real DVC still validates its flags.
                out_template = next(iter(out_entry))
        else:
            out_template = out_entry
        if not out_template:
            continue

        for stage_key, params in foreach.items():
            country = params.get("country")
            wave = params.get("wave")
            table = params.get("table")
            fmt = params.get("format", "parquet")

            if not country or not table:
                continue

            wave_value = wave or None

            output_rel = params.get("output")
            if not output_rel:
                output_rel = (
                    out_template
                    .replace("${item.country}", country)
                    .replace("${item.wave}", (wave or ""))
                    .replace("${item.table}", table)
                    .replace("${item.format}", fmt)
                )
            output_rel = output_rel.replace("//", "/").strip()
            lexical_output_path = Path(os.path.abspath(yaml_path.parent / output_rel))
            output_path = lexical_output_path.resolve()

            yaml_rel = yaml_path.relative_to(root_path)
            stage_ref = f"{yaml_rel.as_posix()}:materialize@{stage_key}"

            stage_map[(country, wave_value, table)] = StageInfo(
                stage_key=stage_key,
                stage_ref=stage_ref,
                country=country,
                wave=wave_value,
                table=table,
                fmt=fmt,
                output_path=output_path,
                lexical_output_path=lexical_output_path,
            )

    return stage_map


def _make_jobs_flag() -> str | None:
    """
    Determine an appropriate make -j flag based on environment or CPU count.
    Returns the flag string (e.g. '-j4') or None if no parallelism is desired.

    ``LSMS_MAKE_JOBS`` overrides the default (``visible_cpus() // 2`` -- the
    cgroup-visible count, GH #764; a parallel wave build sets it per worker,
    see ``_parallel_waves.worker_make_jobs``).  A
    country-level build fans out to one ``python <table>.py`` per wave, so
    ``-jN`` runs N wave builds -- and thus N concurrent large-blob S3 fetches --
    in parallel.  On a host where concurrent multipart S3 reads occasionally
    corrupt a TLS record under load (see ``local_tools._get_file_with_retry``,
    which retries those), set ``LSMS_MAKE_JOBS=1`` to serialize the fetches.
    """
    make_jobs = os.getenv("LSMS_MAKE_JOBS")
    if make_jobs:
        try:
            jobs = int(make_jobs)
        except ValueError:
            jobs = None
    else:
        # GH #764: ``os.cpu_count()`` is the physical node (56 on savio4_htc),
        # not the cgroup the job was given -- a 4-core slice ran ``-j28``.
        # ``visible_cpus`` is the affinity count, capped by Slurm's own
        # allocation when set.
        jobs = max(1, _parallel_waves.visible_cpus() // 2)

    if jobs and jobs > 1:
        return f"-j{jobs}"
    return None


def _issues_log_path() -> Path:
    """Return the path for the auto-generated issues log.

    Resolution order:
      1. ``LSMS_ISSUES_LOG`` environment variable (absolute path override).
      2. ``platformdirs.user_cache_path("lsms_library") / "issues.log"``
         (per-user default, outside the source tree).
      3. Hardcoded fallback ``~/.cache/lsms_library/issues.log`` when
         ``platformdirs`` is not installed.
    """
    override = os.environ.get("LSMS_ISSUES_LOG", "").strip()
    if override:
        return Path(override).expanduser()
    try:
        import platformdirs
        return platformdirs.user_cache_path("lsms_library") / "issues.log"
    except ImportError:
        return Path.home() / ".cache" / "lsms_library" / "issues.log"


def _log_issue(country: str, method: str, waves, error: Exception) -> None:
    """
    Append an issue entry to the user-cache issues log.

    Writes to ``~/.cache/lsms_library/issues.log`` (or the path returned by
    ``_issues_log_path()``) so that the source-tree ``lsms_library/ISSUES.md``
    is never auto-modified.  Set the ``LSMS_ISSUES_LOG`` environment variable
    to redirect to a different file.
    """
    log_path = _issues_log_path()
    timestamp = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%SZ")
    wave_info = ", ".join(waves) if isinstance(waves, (list, tuple)) and waves else "All waves"
    entry = [
        f"## {timestamp} {country} – {method}",
        "",
        f"- Waves: {wave_info}",
        f"- Error: `{type(error).__name__}: {error}`",
        "",
    ]
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with open(log_path, "a", encoding="utf-8") as handle:
        handle.write("\n".join(entry))

def _property_value(instance, prop_name):
    """Retrieve a property directly from the class descriptor, bypassing __getattr__."""
    prop = getattr(type(instance), prop_name, None)
    if isinstance(prop, property):
        return prop.__get__(instance, type(instance))
    raise AttributeError(f"'{type(instance).__name__}' has no attribute '{prop_name}'")


#: What a failed derivation may read as "try the legacy path": the builtins THEMSELVES.
#: A subclass is a statement by whoever raised it -- a strict lever's refusal
#: (``GrainCollapseError``, ``NullReadError``, ``NullIndexKeyError``,
#: ``QuantityImplausibleError``), a malformed mapping table, ``GrainConflict`` -- and a
#: second attempt would answer a question nobody asked (GH #1532).  It is a whitelist so
#: the next guard needs no entry.  ``_rebuild_failure_error`` is a bare ``RuntimeError``
#: and stays on it.  Used only by the dispatch in ``Country.__getattr__``, which no build
#: fingerprint reaches.
_GENERIC_BUILD_FAILURES = frozenset({FileNotFoundError, KeyError, ValueError, RuntimeError})


def _rebuild_failure_error(country_name: str, method_name: str) -> RuntimeError:
    """Construct a clear RuntimeError for exhausted build fallbacks.

    Used at every site where the library could not materialize a
    table via any path.  Message enumerates the common root causes
    so callers can diagnose without reading the library source.
    """
    return RuntimeError(_rebuild_failure_message(country_name, method_name))


def _rebuild_failure_message(country_name: str, method_name: str) -> str:
    """Describe exhausted fallbacks for both ordinary and lost-wave failures."""
    var_path = data_root(country_name) / "var" / f"{method_name}.parquet"
    return (
        f"Could not materialize {country_name}/{method_name}: no wave-level "
        f"build succeeded and no cached parquet was found at {var_path}.\n\n"
        f"Common causes:\n"
        f"  - installed via `pip install git+https://...` without the .dvc "
        f"metadata needed to rebuild from source;\n"
        f"  - LSMS_DATA_DIR points to an empty or stale cache location;\n"
        f"  - DVC credentials are missing or misconfigured;\n"
        f"  - the raw .dta source files have not been dvc-pulled.\n\n"
        f"See README.org for supported install and data-access patterns."
    )


class InTreeParquetWarning(UserWarning):
    """A ``*.parquet`` was found inside the config tree (``countries_root()``).

    GH #803.  The library reads harmonized parquets from ``data_root()`` only;
    a parquet sitting next to a wave script is an artefact of running that
    script from a checkout that is not the imported package (``to_parquet``
    -> ``_resolve_data_path`` redirects only when the *caller's file* is under
    ``countries_root()``; otherwise the literal relative path is written --
    the write-side ``.pth`` trap, see CLAUDE.md "Data Access").  Before #803
    such a file was *preferred* to running the wave script, and being
    hashless it graded ``legacy`` at the v0.8.0 gate, so the stale frame was
    concatenated and stamped with a fresh hash.  It is now ignored and
    reported once per path.
    """


_INTREE_ARTEFACTS_WARNED: set[Path] = set()


def _warn_intree_parquet_artefact(path: Path, owner: str, table: str) -> None:
    """Report -- once per path -- a parquet artefact inside the config tree.

    Pure reporting: it never reads the file and never changes what any
    build writes (it is in ``_build_registry._EXCLUDED_CALLABLES`` for that
    reason).  Callers have already established ``path.exists()``.
    """
    if path in _INTREE_ARTEFACTS_WARNED:
        return
    _INTREE_ARTEFACTS_WARNED.add(path)
    warnings.warn(
        f"{owner}/{table}: ignoring in-tree parquet {path} (GH #803). "
        f"Parquets inside the config tree are never read; this one was "
        f"written by a script run from a checkout that is not the imported "
        f"package (the write-side .pth trap -- CLAUDE.md 'Data Access'). "
        f"Delete it, e.g. `find {countries_root()} -name '*.parquet' -delete`.",
        InTreeParquetWarning,
        stacklevel=3,
    )


# Module-level parse cache for data_info.yml, keyed on the file's CONTENT
# hash (not mtime).  Re-parsing YAML on every wave on every cache-hash
# computation was ~3.7 ms/wave and dominated the L2 read gate; Wave
# objects are recreated on each ``country[wave]`` access so an
# instance-level cache wouldn't persist.  Keying on the content hash
# keeps this correct under edits (an edit changes the hash -> cache miss
# -> reparse) while making repeat reads ~free.
_DATA_INFO_CACHE: dict[str, dict[str, Any]] = {}

# ``.org`` files in a country/wave ``_/`` dir that are build-time inputs
# (food_items.org, categorical_mapping.org, unit_labels.org, ...) belong
# in the cache hash: a script reads them at build time and bakes the
# result into the parquet, so an edit must invalidate.  We hash *all*
# ``*.org`` in the relevant ``_/`` dir except the ones below, which are
# pure documentation never read by a build step -- hashing them would
# cause a spurious full-country rebuild on a docs edit.
_ORG_HASH_SKIP = {"CONTENTS.org"}
# Build-input file suffixes content-hashed from a country/wave _/ dir (helper
# module bodies + data/conversion tables).  .org is handled separately (skip
# list above).  Build OUTPUTS go to the cache (data_root()), not _/, so every
# matching _/ file is a committed build input (GH #522, rounds 7-8).
_BUILD_INPUT_SUFFIXES = {".py", ".csv", ".json", ".txt", ".tab", ".tsv"}


def _country_script_dvc_hash_parts(country_dir: Path, script: Path) -> list[str]:
    """Portable, sidecar-only input identities for one country-table script."""
    try:
        paths = {
            Path(os.path.normpath(script.parent / ref))
            for ref in scan_script_data_refs(script)
            if "\x00" not in ref and not Path(ref).is_absolute()
        }
    except UnicodeDecodeError:
        # The shared literal scanner expects UTF-8. Keep the script's byte
        # hash even when it cannot discover literal inputs for this encoding.
        return []
    parts = []
    for path in sorted(paths):
        if not path.is_relative_to(country_dir):
            continue
        sidecar = path.with_name(path.name + ".dvc")
        relative = sidecar.relative_to(country_dir)
        # Config can select its root. Below that root, don't traverse links
        # or try to hash a payload, a directory, or another non-regular file.
        parent = country_dir
        try:
            for component in relative.parts[:-1]:
                parent /= component
                if not stat.S_ISDIR(parent.lstat().st_mode):
                    break
            else:
                if stat.S_ISREG(sidecar.lstat().st_mode):
                    digest = cached_file_hash(sidecar)
                    if digest is not None:
                        # A POSIX byte filename can contain surrogateescape
                        # characters even though the table hash input is UTF-8.
                        key = json.dumps(relative.as_posix(), ensure_ascii=True)
                        parts.append(f"csrc:{key}={digest}")
        except (OSError, UnicodeEncodeError):
            continue
    return parts


def _parse_data_info_cached(path: Path, content_hash: str | None) -> dict[str, Any]:
    """Parse a ``data_info.yml`` once per distinct content hash."""
    if content_hash is None:
        return {}
    cached = _DATA_INFO_CACHE.get(content_hash)
    if cached is not None:
        return cached
    try:
        with open(path, "r", encoding="utf-8") as fh:
            parsed = load_yaml(fh)
    except (OSError, yaml.YAMLError):
        parsed = {}
    if not isinstance(parsed, dict):
        parsed = {}
    _DATA_INFO_CACHE[content_hash] = parsed
    return parsed


# Keys of a ``data_scheme.yml`` entry that name something OTHER than a column.
# ``aggregation`` is a historical reservation that core never honoured and,
# under the GH #323 no-aggregation-in-core policy, never will; it stays here
# only so an old config carrying one is not mistaken for a required column.
_SCHEME_NON_COLUMN_KEYS = frozenset({"index", "materialize", "backend",
                                     "aggregation"})


def _required_scheme_columns(scheme_entry: Any) -> list[str]:
    """Columns a ``data_scheme.yml`` entry declares REQUIRED.

    Every entry key that is not structural metadata and is not marked
    ``optional: true``.  Single source of truth for the required-vs-optional
    reading of a scheme entry, shared by ``Wave.grab_data``'s dropped-sub-df
    check and ``Country._assert_built_required_columns`` -- two guards that
    must agree on what "required" means or one of them lies.
    """
    if not isinstance(scheme_entry, dict):
        return []
    return [
        k for k, v in scheme_entry.items()
        if isinstance(k, str) and k not in _SCHEME_NON_COLUMN_KEYS
        and not (isinstance(v, dict) and v.get("optional"))
    ]


def _optional_scheme_columns(scheme_entry: Any) -> list[str]:
    """Columns a ``data_scheme.yml`` entry declares ``optional: true`` -- the
    complement, within the declared columns, of :func:`_required_scheme_columns`
    (same reading, so the two cannot drift)."""
    if not isinstance(scheme_entry, dict):
        return []
    required = set(_required_scheme_columns(scheme_entry))
    return [k for k in scheme_entry
            if isinstance(k, str) and k not in _SCHEME_NON_COLUMN_KEYS
            and k not in required]


# GH #1218 / PR #1221 follow-up: the ``attrs`` key that marks a frame built by
# ``_empty_declared_frame`` or an original successful zero-row YAML witness
# (GH #1292). Such a frame is an ANSWER, not a BUILD, so no cache write may
# store it: written to L2-country with the descent's union manifest, it would claim
# 0 rows for waves that have rows (measured, Iraq ``shocks``: 8,812 rows of
# 2012 served as 0).  Every write of a ``load_from_waves`` result checks it via
# ``_is_constructed_empty``.
_CONSTRUCTED_EMPTY_ATTR = "_constructed_empty"


def _is_constructed_empty(obj: Any) -> bool:
    """True for a marked zero-row answer (constructed or original; never cache it).

    Requires 0 rows as well as the marker: ``attrs`` can ride onto a frame
    with rows (``reindex``, ``combine_first``, ``align``, ``.loc``
    enlargement in pandas 3), and such a frame must never skip a write."""
    return (isinstance(obj, pd.DataFrame) and len(obj) == 0
            and obj.attrs.get(_CONSTRUCTED_EMPTY_ATTR) is True)


def _constructed_wave_empty(witnesses) -> pd.DataFrame:
    """Use the cold successful-empty concat and the usual finalizer."""
    frame = pd.concat(witnesses, axis=0, sort=False)
    frame.attrs[_CONSTRUCTED_EMPTY_ATTR] = True
    return frame


def _empty_declared_frame(scheme_entry: Any) -> pd.DataFrame:
    """A 0-row frame with a table's DECLARED shape (GH #1039).

    The declared index levels (``str``, as a built index's are) as its index
    and every declared column, required and ``optional: true``, in original
    declaration order with its explicitly declared dtype (GH #1218).
    Canonical dtypes still take priority in ``_finalize_result``.  It answers
    a request whose waves all lack the table on a no-builder route
    (GH #1039/#1099): 0 rows, as a warm cache would serve, shaped so
    that ``Country._assert_built_required_columns`` reads it as a well-formed
    empty table rather than as a build that lost its columns.
    """
    entry = scheme_entry if isinstance(scheme_entry, dict) else {}
    levels = _declared_index_levels(entry)
    declared = set(_required_scheme_columns(entry)) | set(_optional_scheme_columns(entry))
    columns = [c for c in entry if c in declared and c not in levels]
    empty = pd.DataFrame({c: pd.Series(dtype="str" if c in levels else object)
                          for c in levels + columns})
    empty = empty.set_index(levels) if levels else empty
    # Interpret extended type declarations only for constructed empty payloads.
    # Keep the existing string index and populated-frame coercion unchanged.
    payload_types = {}
    for c in columns:
        value = entry[c]
        if isinstance(value, dict) and isinstance(value.get("type"), str):
            payload_types[c] = value["type"]
        else:
            payload_types[c] = value
    # Empty calendars need no value inference (GH #1218; ledger sections 2/4).
    # They are built at the library's stored date resolution, microseconds
    # (GH #1045: ``datetime_parse`` spells it ``"datetime64[us]"``; it has no
    # named constant), not whatever pandas infers for an empty object column
    # (``[s]``).  ``_coerce_datetime_column`` passes a datetime64 column
    # through untouched, so neither enforcer re-parses or re-resolves it.
    for c, declared_type in payload_types.items():
        target = (_SCHEME_DTYPE_MAP.get(declared_type)
                  if isinstance(declared_type, str) else None)
        if isinstance(target, str) and target == "to_datetime":
            empty[c] = pd.Series([], index=empty.index, dtype="datetime64[us]")
    _enforce_declared_dtypes(empty, payload_types)
    # Served, never cached: every cache write of a load_from_waves result
    # skips a frame carrying this marker (see _CONSTRUCTED_EMPTY_ATTR).
    empty.attrs[_CONSTRUCTED_EMPTY_ATTR] = True
    return empty


def _apply_build_categorical_mappings(country: str, frame: pd.DataFrame) -> pd.DataFrame:
    """Use the normal mapper where its labels are baked into a build output.

    Keep this delegation in the mapper's module so the existing build-closure
    resolver sees the method and its helpers (GH1454; task ledger §2/§5).
    The ordinary post-read mapper and its callers are unchanged.
    """
    return Country(country)._apply_categorical_mappings(frame)


class Wave:
    """A single survey wave within a country.

    Typically obtained via bracket notation on a
    :class:`Country`::

        wave = uga['2019-20']
        df = wave.household_roster()

    Parameters
    ----------
    year : str
        Wave label (e.g. ``'2019-20'``).
    wave_folder : str
        Subdirectory name on disk (may differ from *year* for
        multi-round surveys).
    country : Country
        Parent country instance.
    """

    def __init__(self, year: str, wave_folder: str, country: Country) -> None:
        self.year = year
        self.country = country
        self.name = f"{self.country.name}/{self.year}"
        self.folder = f"{self.country.name}/{wave_folder}"
        self.wave_folder = wave_folder


    def __getattr__(self, method_name):
        '''Dynamically create data-access methods for attributes in the data_scheme.

        For example, `wave.food_acquired()` will call `self.grab_data('food_acquired')`
        if 'food_acquired' is in the data scheme but not an existing method.
        '''
        # Allow direct data_scheme access via the property descriptor
        if method_name == 'data_scheme':
            return _property_value(self, 'data_scheme')

        # Reentrancy guard: if we're already inside __getattr__, don't recurse
        if self.__dict__.get('_in_getattr'):
            raise AttributeError(f"'{type(self).__name__}' has no attribute '{method_name}'")

        # Resolve data_scheme via the property descriptor directly (avoids __getattr__)
        wave_scheme = _property_value(self, 'data_scheme')
        country_scheme = _property_value(self.country, 'data_scheme')

        self.__dict__['_in_getattr'] = True
        try:
            if method_name in wave_scheme or method_name in country_scheme:
                def method(*, _with_origin: bool = False):
                    if _with_origin:
                        return self.grab_data(method_name, _with_origin=True)
                    return self.grab_data(method_name)
                method.__doc__ = f"Return {method_name} for wave {self.year}."
                method.__name__ = method_name
                method._ordered_column_supplier = _wave_column_schema.DirectYAMLSchemaOrigin
                return method
            raise AttributeError(f"'{type(self).__name__}' has no attribute '{method_name}'")
        finally:
            self.__dict__.pop('_in_getattr', None)
        
    @property
    def file_path(self) -> Path:
        return countries_root() / self.folder

    @property
    def sources(self):
        """Inspect tracked source files and read them without harmonization."""
        from .source_access import WaveSources

        return WaveSources(self)

    @property
    def resources(self) -> dict[str, Any]:
        """Load the data_info.yml that describes table structure, merges, etc."""
        info_path = self.file_path / "_" / "data_info.yml"
        if not info_path.exists():
            # warnings.warn(f"File not found: {info_path}")
            return {}
        with open(info_path, 'r', encoding="utf-8") as file:
            return load_yaml(file)

    @property
    def features(self) -> list[str]:
        """The tables this wave provides -- a synonym for :attr:`data_scheme`.

        Same synonym as :attr:`Country.features`, for the same reason: the
        library says *feature* nearly everywhere, while the attribute was
        named after the ``data_scheme.yml`` file it reads.

        The wave-level list is the wave's OWN declarations and need not match
        its country's -- a table wired for some waves and not others is the
        normal case, and comparing ``country.features`` with
        ``wave.features`` is how you see which.

        **A wave does not list the runtime-derived tables, and that is
        correct.**  ``food_expenditures``, ``food_prices``,
        ``food_quantities`` and ``household_characteristics`` are built in
        ``Country.__getattr__`` from ``_aggregate_wave_data(waves, ...)`` --
        a concatenation ACROSS waves -- so they are country-level by
        construction rather than something a wave failed to declare.  Uganda:
        country 28, wave 23, the difference being exactly those.
        """
        return self.data_scheme

    @property
    def data_scheme(self) -> list[str]:
        # A wave with no ``_/`` directory simply declares no tables
        # (e.g. a partially-wired survey where a wave is auto-discovered
        # from ``Documentation/SOURCE.org`` but not yet wired -- and the
        # empty ``_/`` dir is absent on a fresh checkout since git does
        # not track empty directories).  Treat as empty rather than
        # raising FileNotFoundError, which otherwise poisons every
        # Country-level ``load_from_waves`` call (GH #274).
        _wave_dir = self.file_path / "_"
        if not _wave_dir.is_dir():
            # GH #329: a missing _/ is tolerated (an auto-discovered wave not
            # yet wired legitimately has an empty, git-untracked _/), but it is
            # indistinguishable from a BROKEN checkout (failed dvc pull, sparse
            # / shallow clone, interrupted git checkout) where a wave that
            # should contribute data silently contributes nothing -- a
            # quiet-wrong-answer (fewer waves than expected, no error) that is
            # worse than a loud one for a completeness-sensitive data library.
            # Surface it via logger.warning so the absence is at least visible
            # when debugging an incomplete table, without spamming a
            # UserWarning for every legitimately-unwired stub on every call.
            # (Marking intentional stubs to silence even this is a deferred
            # refinement; see GH #329.)
            logger.warning(
                "no _/ directory for wave %s -- this wave declares no tables. "
                "If this wave is expected to be wired, check for a partial "
                "checkout or a failed dvc pull (GH #329).",
                self.file_path,
            )
            return []
        wave_data = [f.stem for f in _wave_dir.iterdir() if f.suffix == '.py' and f.stem not in [f'{self.wave_folder}']]
        # Customed
        replace_dic = { 'other_features': ['cluster_features']}
        # replace the key with the value in the dictionary
        for key, value in replace_dic.items():
            if key in wave_data:
                wave_data.remove(key)
                wave_data.extend(value)

        data_info = self.resources
        if data_info:
           wave_data.extend([key for key in data_info.keys() if key not in ['Wave', 'Country']])
        return list(set(wave_data))

    def _input_hash(self, table: str) -> str | None:
        """Content hash of every input that determines this wave's
        contribution to *table*'s harmonized parquet.

        Used by the L2 cache layer (v0.8.0) to detect stale wave-level
        parquets.  Returns ``None`` when the wave has no ``_/`` directory
        (nothing to verify -> caller preserves "read if present").

        Inputs hashed (all small files; the multi-MB ``.dta`` is never
        read -- its DVC sidecar md5 stands in via
        :func:`source_fingerprint`):

        - ``LSMS_CACHE_SCHEMA`` (library-wide extraction-logic version);
        - the wave's ``data_info.yml`` (column maps / merges / derived);
        - the wave-module formatting functions
          (``{wave_folder}.py``, ``mapping.py``);
        - wave/country build Org inputs and inherited global categorical tables;
        - YAML-path: the DVC fingerprint of each declared source file;
        - script-path: the ``_/{table}.py`` text plus the fingerprints of
          any data files it references as string literals.

        Deliberately excluded: post-read transforms (kinship, spellings,
        post-read categorical application, ``_join_v_from_sample``) -- they
        re-run on every read. Mapping tables consumed during extraction ARE
        build inputs and must invalidate the wave parquet.
        """
        wave_dir = self.file_path / "_"
        if not wave_dir.is_dir():
            return None
        di_hash = cached_file_hash(wave_dir / "data_info.yml")
        parts = [
            f"schema={LSMS_CACHE_SCHEMA}",
            f"wave={self.year}",
            f"table={table}",
            "data_info=" + (di_hash or "none"),
        ]
        for mod in (f"{self.wave_folder}.py", "mapping.py"):
            parts.append(f"mod:{mod}=" + (cached_file_hash(wave_dir / mod) or "none"))
        # Build-time .org inputs in this wave's _/ (e.g. wave-local
        # food_items.org / mapping tables).  CONTENTS.org and friends are
        # skipped (docs, never read by a build step).
        for org in sorted(wave_dir.glob("*.org")):
            if org.name in _ORG_HASH_SKIP:
                continue
            parts.append(f"org:{org.name}=" + (cached_file_hash(org) or "none"))
        # GH #953: a level's categorical_mapping/ directory is the same level
        # as its categorical_mapping.org; glob("*.org") does not descend, so
        # without this an edit there would invalidate nothing.  Appends
        # nothing when the directory is absent, so existing hashes are stable.
        parts += _categorical_dir_hash_parts("org", wave_dir)

        # Inherited mappings can be baked into YAML extraction or scripts
        # (GH #757; .coder/ledger/757-wave-categorical-inputs.md sections 2-5).
        # Match Country.categorical_mapping's roots, conservatively hashing
        # whole files just as the wave/country build-input loops already do.
        cdir = self.country.file_path / "_"
        global_cm_dir = Path(str(files("lsms_library") / "categorical_mapping"))
        for prefix, directory in (("corg", cdir), ("gorg", global_cm_dir)):
            for org in sorted(directory.glob("*.org")):
                if org.name not in _ORG_HASH_SKIP:
                    parts.append(f"{prefix}:{org.name}=" + (cached_file_hash(org) or "none"))
        parts += _categorical_dir_hash_parts("corg", cdir)
        global_file = Path(str(files("lsms_library"))) / CATEGORICAL_MAPPING_FILE
        if global_file.is_file():
            parts.append("gorg:" + CATEGORICAL_MAPPING_FILE + "="
                         + (cached_file_hash(global_file) or "none"))
        if not categorical_mapping_files(cdir):
            # The parent is a fallback for this one level, not a second
            # country build directory. An unused fallback must not invalidate.
            parent = self.country.file_path.parent / "_"
            fallback = parent / CATEGORICAL_MAPPING_FILE
            parts.append("parent_cmap=" + (cached_file_hash(fallback) or "none"))
            parts += _categorical_dir_hash_parts("parent_cmap", parent)

        # Sample hooks that use the crosswalk before caching need the
        # selected private inputs too. Installed JSON is in binp below.
        if table == "sample" and self.year == "2021-22":
            if self.country.name == "Benin":
                # #1738 verifies *both* maps before setting the proxy and
                # stamping inferred links. Mark the bundled choice too,
                # retiring old waves built under a now-removed override.
                parts.extend(self.country._panel_json_hash_parts())
            else:
                # The other three proxy hooks only consult membership.
                from .ehcvm import _panel_proxy_maps
                override = _panel_proxy_maps(self.country.name).get("panel_ids")
                if override is not None and override.parent != cdir:
                    parts.append("private-panel-ids=" + (cached_file_hash(override) or "none"))

        data_info = _parse_data_info_cached(wave_dir / "data_info.yml", di_hash)
        block = data_info.get(table) if isinstance(data_info, dict) else None
        if block:
            # YAML path: resolve each declared file exactly as
            # Wave.grab_data does (``file_path / "Data" / fn`` then
            # normpath), which handles both bare names (``foo.dta``) and
            # ``../Data/foo.dta``-style entries.
            for fn in sorted(set(_collect_file_paths_from_block(block))):
                data_path = Path(os.path.normpath(self.file_path / "Data" / fn))
                parts.append("src:" + source_fingerprint(data_path))
            internal_date = internal_date_operand_fingerprint(
                self.country.name, self.year, table)
            if internal_date is not None:
                parts.append(internal_date)
        else:
            # Script path: the script text is the primary input; literal
            # data refs are folded in best-effort (see CRITICAL-1 in the
            # design doc for the residual dynamic-path gap).
            script = wave_dir / f"{table}.py"
            parts.append(f"script:{table}.py=" + (cached_file_hash(script) or "none"))
            for ref in sorted(set(scan_script_data_refs(script))):
                data_path = Path(os.path.normpath(self.file_path / "Data" / ref))
                parts.append("sref:" + source_fingerprint(data_path))
            # GH #1045: an internal month need not declare a public date
            # column or make every country's shocks depend on the parser.
            internal_month = internal_month_operand_fingerprint(
                self.country.name, self.year, table)
            if internal_month is not None:
                parts.append(internal_month)

        # Every build module in the wave + country _/ dirs contributes to the
        # parquet via DYNAMIC dispatch (out-of-process scripts, df_edit hooks,
        # spec_from_file_location LOCAL helpers like Nigeria _age_helpers.py).
        # Two layers (GH #522): (1) file-hash each module's OWN body -- so e.g.
        # _age_helpers.py's _clean_year/apply_age_handler is versioned; (2) fold
        # the lsms_library-import CLOSURES those modules reach (age_handler,
        # conversion_table_matching_global, ...).  Best-effort under the normal
        # warning policy; callers promoting RuntimeWarning to errors can make
        # this wave-level gate raise.
        try:
            cdir = self.country.file_path / "_"
            wave_pys = tuple(sorted(str(p) for p in wave_dir.glob("*.py"))) if wave_dir.is_dir() else ()
            country_pys = tuple(sorted(str(p) for p in cdir.glob("*.py"))) if cdir.is_dir() else ()
            # (1) content-hash EVERY build INPUT in the wave + country _/ dirs --
            # .py helper bodies AND .csv/.json/.txt conversion tables (e.g. Malawi
            # ihs3_conversions.csv -> cfactor -> Quantity_kg, baked and not
            # re-applied on read) -- keyed by filename -> machine-independent
            # (GH #522, rounds 7-8).  Outputs go to the cache, not _/, so every
            # such file is a committed build input.
            for d in (wave_dir, self.country.file_path / "_"):
                if not d.is_dir():
                    continue
                for p in sorted(d.glob("*")):
                    if p.suffix.lower() in _BUILD_INPUT_SUFFIXES:
                        parts.append(f"binp:{p.name}=" + (cached_file_hash(p) or "none"))
            # (2) import-closure fold; two calls so the country tuple memoises
            # ONCE across waves (a combined tuple differs per wave).
            fw_w = framework_imports_fingerprint(wave_pys)
            fw_c = framework_imports_fingerprint(country_pys)
            if fw_w or fw_c:
                parts.append(f"fwimp={fw_w}:{fw_c}")
        except Exception as exc:
            warnings.warn(
                f"Framework import fingerprint unavailable for {self.file_path} "
                f"table {table!r}; cache invalidation is degraded: "
                f"{type(exc).__name__}: {exc}",
                RuntimeWarning, stacklevel=2,
            )

        # Build-path framework transform CODE (GH #522 / cache step 2): version
        # the @build_transform closure relevant to this table, so editing e.g.
        # apply_derived / food_acquired_to_canonical invalidates the L2-wave
        # parquet.  Degrades to "none" (closure unversioned -> read-if-present),
        # never raises out of the hash.  See lsms_library/_build_registry.py.
        try:
            parts.append("btf=" + build_transforms_fingerprint(table))
        except Exception:
            parts.append("btf=none")

        # GH #1983: the country's missing-code files (curated decisions and
        # the generated tier-A table), BY NAME and only where present -- a
        # country without them keeps every hash it had.  ``.yml`` is not in
        # _BUILD_INPUT_SUFFIXES, and adding it would move every hash.
        from .missing_codes import config_hash_parts
        parts.extend(config_hash_parts(self.country.file_path))

        return hashlib.sha256("\x1f".join(parts).encode()).hexdigest()

    @property
    def formatting_functions(self) -> dict[str, Callable[..., Any]]:
        function_dic = self.country.formatting_functions
        for file in {f"{self.wave_folder}.py", "mapping.py"}:
            file_path = self.file_path / "_" / file
            if file_path.exists():
                function_dic.update(
                    get_formatting_functions(file_path,
                                             name=f"formatting_{self.wave_folder}"))
        return function_dic

    def column_mapping(self, request: str, data_info: dict[str, Any] | None = None) -> dict[str, Any]:
        """
        Retrieve column mappings for a given dataset request and map into a 
        dictionary to be ready for df_data_grabber.

        Input:
                request: str, the request data name in data_scheme 
                (e.g. 'cluster_features', 'household_roster', 'food_acquired', 
                'interview_date')

        Output:
                final_mapping: dict, {file_name: {'idxvars': idxvar_dic, 
                'myvars': myvars_dic}}

        Example:
                {'data_file.dta': {'idxvars': {'cluster': ('cluster', 
                <function format_id at 0x7f7f5b3f6c10>)}), 
                'myvars': {'region': ('region', <function format_id 
                at 0x7f7f5b3f6c10>), 
                'urban': ('urban', <function format_id at 0x7f7f5b3f6c10>)}}}
        """
        # data_info = self.resources[request]
        
        formatting_functions = self.formatting_functions

        # A function whose name matches a declared data_scheme table is that
        # table's df_edit hook (dispatched per-table as
        # ``final_mapping['df_edit']`` below), NOT a per-cell column formatter.
        # Guard against a myvar that happens to share a name with such a table
        # hook -- e.g. the legacy ``interview_date`` cover-page myvar inside an
        # EHCVM ``household_roster`` colliding with the country-module
        # ``interview_date(df)`` visit-melt hook.  Auto-binding the df-level
        # hook as a per-cell formatter applies it to a scalar string and raises
        # ``AttributeError`` (masked downstream as a misleading ``KeyError``),
        # breaking the roster build / silently dropping waves (GH #476).  Such
        # a myvar is treated as a plain column rename, exactly as it was before
        # the table hook existed; the table's own df_edit dispatch is
        # unaffected.
        declared_tables = set(
            ((self.country.resources or {}).get('Data Scheme') or {}).keys()
        )

        def map_formatting_function(var_name, value, format_id_function = False):
            """Applies formatting functions if available, otherwise uses defaults."""
            if isinstance(value, list) and isinstance(value[-1], dict):
                # Accept both 'mapping' and 'mappings' (Mali uses the plural form)
                if value[-1].get('mapping') or value[-1].get('mappings'):
                    mapping_steps = value[-1].get('mapping') or value[-1].get('mappings')
                    # given a direct mapping dictionary like {Male: M, Female: F}
                    if isinstance(mapping_steps, dict):
                        return (value[:-1], mapping_steps)
                    # given a single string which is a function nuame:
                    elif isinstance(mapping_steps, str):
                        return (value[:-1], formatting_functions[mapping_steps])
                    #given a list requiring a categorical_mapping table ['harmonize_food', 'original_key', 'mapped_key']
                    elif isinstance(mapping_steps, list) and all(not isinstance(step, list) for step in mapping_steps):
                        cat_table = self.categorical_mapping[mapping_steps[0]]
                        mapping_dic = cat_table.set_index(mapping_steps[1])[mapping_steps[2]].to_dict()
                        if var_name in formatting_functions:
                            return (value[:-1], (formatting_functions[var_name], mapping_dic))
                        else:
                            return (value[:-1], mapping_dic)
                    #give a list but include another list which means requiring applying function and then categorical_mapping table
                    else:
                        mapping = ()
                        for i in mapping_steps:
                            if isinstance(i, str) and i in formatting_functions:
                                # If the first element is a function name, we apply it first
                                mapping = mapping+(formatting_functions[i])
                                break
                            elif isinstance(i, list) and len(i) == 3:
                                # If the first element is a list, we apply categorical mapping
                                cat_table = self.categorical_mapping[i[0]]
                                mapping = mapping + (cat_table.set_index(i[1])[i[2]].to_dict(),)
                                break

                        return (value[:-1], mapping)    
                else:
                    return tuple(value)
            if var_name in formatting_functions and var_name not in declared_tables:
                # Named formatting functions for idxvars (e.g., Benin's `i()`)
                # expect composite keys (list values like [grappe, menage]).
                # When the value is a simple string (single column), use
                # format_id instead to avoid passing scalars to a function
                # that expects a Series row.
                if not (format_id_function and isinstance(value, str)):
                    return (value, formatting_functions[var_name])
            if format_id_function:
                return (value, format_id)
            return value
            


        files = data_info.get('file')
        idxvars = data_info.get('idxvars')
        myvars = data_info.get('myvars')
        final_mapping = dict()
        final_mapping['df_edit'] = formatting_functions.get(request)
        # GH #1045: a dict-valued myvar with a `datetime:` key is a declarative
        # calendar spec.  Its source columns are extracted under temporary
        # names and parsed by grab_data (apply_datetime_specs) before the df_edit
        # hook runs.
        datetime_specs = {key: value for key, value in (myvars or {}).items()
                          if is_datetime_spec(value)}
        myvars = {key: value for key, value in (myvars or {}).items()
                  if key not in datetime_specs}
        for key, spec in datetime_specs.items():
            myvars.update(spec_source_vars(key, spec))
        if datetime_specs:
            # Only when present: callers that unpack the mapping as
            # ``{file: ...}`` (ehcvm's raw-input lookup) must not see a new key.
            final_mapping['datetime_specs'] = datetime_specs
        idxvars_updated = {key: map_formatting_function(key, value, format_id_function = True) for key, value in idxvars.items()}
        myvars_updated = {key: map_formatting_function(key, value) for key, value in myvars.items()}

        def file_record(index, variables, options):
            record = {'idxvars': index, 'myvars': variables}
            if 'stata_missing_map' in options:
                record['stata_missing_map'] = options['stata_missing_map']
            return record

        if isinstance(files, str):
            final_mapping[files] = file_record(idxvars_updated, myvars_updated, data_info)
            return final_mapping
        
        if isinstance(files, list):
            for i in files:
                if isinstance(i, dict):
                    idxvars_override = idxvars_updated.copy()
                    myvars_override = myvars_updated.copy()
                    file_name, overrides = next(iter(i.items()))
                    file_options = {key: data_info[key] for key in ('stata_missing_map',) if key in data_info}
                    for key, val in overrides.items():
                        if key == 'stata_missing_map':
                            file_options[key] = val
                            continue
                        if key in datetime_specs or is_datetime_spec(val):
                            # GH #1045: the spec's temporary source columns
                            # were expanded once for every file; a per-file
                            # override would be silently dropped.
                            raise ValueError(
                                f"{request}: a per-file override of the datetime "
                                f"spec {key!r} ({file_name}) is not supported; "
                                f"give every file the same source variables")
                        if key == 't':
                            idxvars_override[key] = (idxvars_updated[key][0], lambda x, val=val: val)
                        elif key in idxvars:
                            idxvars_override[key] = map_formatting_function(key, val, format_id_function = True)
                        else:
                            myvars_override[key] = map_formatting_function(key, val)
                    final_mapping[file_name] = file_record(idxvars_override, myvars_override, file_options)
                else:
                    final_mapping[i] = file_record(idxvars_updated, myvars_updated, data_info)
                
            return final_mapping
        
    @property
    def categorical_mapping(self) -> dict[str, pd.DataFrame]:
        # The wave level: categorical_mapping.org and/or categorical_mapping/
        # (GH #953).  Whole-table over the country's merged tables, even for
        # _ADDITIVE_CATEGORICAL_TABLES -- pinned report-only, not changed here.
        dic = dict(self.country.categorical_mapping)
        dic.update(load_categorical_level(
            self.file_path / "_", packaged_level=Path("countries") / self.folder / "_"))
        return dic

    @property
    def documentation_path(self) -> Path:
        """Path to ``<wave>/Documentation/``."""
        return self.file_path / "Documentation"

    @property
    def license(self) -> str:
        """Verbatim contents of ``<wave>/Documentation/LICENSE.org``.

        Whatever's in the file --- a URL, full terms text, or both ---
        is what the user gets.  No format-dependent fork.  Empty
        string if the file is missing (with a warning).
        """
        license_path = self.documentation_path / "LICENSE.org"
        if license_path.exists():
            with open(license_path, 'r', encoding="utf-8") as file:
                return file.read()
        warnings.warn(f"License file not found: {license_path}")
        return ""

    @property
    def data_source(self) -> str:
        """Verbatim contents of ``<wave>/Documentation/SOURCE.org``.

        Typically a one-line catalog URL, but the API doesn't promise
        that --- whatever's in the file is what gets returned.  Empty
        string if the file is missing (with a warning).
        """
        source_path = self.documentation_path / "SOURCE.org"
        if source_path.exists():
            with open(source_path, 'r', encoding="utf-8") as file:
                return file.read()
        warnings.warn(f"Data source not found: {source_path}")
        return ""

    @property
    def mapping(self) -> dict[str, Any]:
        return {**self.categorical_mapping, **self.formatting_functions}

    def _required_scheme_columns(self, request: str) -> list[str]:
        """Columns the country's ``data_scheme`` declares REQUIRED for *request*."""
        scheme_map = (self.country.resources or {}).get('Data Scheme') or {}
        return _required_scheme_columns(scheme_map.get(request))

    def _cartesian_keys(self, left: pd.DataFrame, right: pd.DataFrame,
                        keys: list[str]) -> pd.DataFrame | None:
        """The key values on which merging ``left`` and ``right`` is CARTESIAN.

        Returns a frame indexed by the offending key value(s) with columns
        ``n`` (rows in ``left``) and ``m`` (rows in ``right``), or ``None``
        when the merge is safe.

        The test is EXACT -- sound *and* complete -- not a heuristic.  A join
        on ``keys`` is many-to-many precisely when some key value is duplicated
        in BOTH frames: that value alone then contributes ``n x m`` output rows
        where an honest join would contribute at most ``max(n, m)``.  So we
        intersect the key values duplicated in ``left`` with those duplicated
        in ``right``; a non-empty intersection *is* the cartesian, and an empty
        one proves the merge is 1:1 / 1:m / m:1 (every row of the finer side
        matches at most one row of the coarser).

        A row-count ceiling (``len(result) <= len(left) + len(right)``) was
        tried first and rejected: sound but NOT complete.  A small explosion
        hides under it -- two 3-row frames sharing one 2x2 key and one 1x1 key
        yield 5 rows, never exceeding the 6-row ceiling -- so it would wave
        through exactly the cartesians hardest to catch by eye.

        ``dropna=False`` is deliberate.  ``pd.merge`` MATCHES null keys to each
        other, so a null key value duplicated on both sides is a cartesian like
        any other -- and a common one, since a failed upstream extraction lands
        every one of its rows on the same null key.
        """
        if not keys:
            return None
        n = left.groupby(keys, dropna=False, observed=True).size().rename('n')
        m = right.groupby(keys, dropna=False, observed=True).size().rename('m')
        both = pd.concat([n, m], axis=1, join='inner')
        both = both[(both['n'] > 1) & (both['m'] > 1)]
        return both if len(both) else None

    def _merge_subframes(self, left: pd.DataFrame, right: pd.DataFrame,
                         merge_on: list[str], request: str,
                         lname: str, rname: str,
                         how: str = 'outer') -> pd.DataFrame:
        """Merge two ``dfs:`` sub-frames, refusing to MANUFACTURE rows.

        GH #323, site 4 -- the upstream one.  A ``dfs:`` block joins its
        sub-frames on the declared ``merge_on`` keys with an outer merge.  When
        BOTH sub-frames are finer-grained than ``merge_on`` -- e.g. two
        HOUSEHOLD-grain frames joined on the CLUSTER key ``v`` -- the merge is
        many-to-many and yields a cartesian product *within each key group*.
        ``_normalize_dataframe_index`` then quietly mopped the explosion up
        with its duplicate collapse, so the table looked clean while most of its
        rows were phantoms.  This site does not lose data; it INVENTS it, and
        every other #323 site is downstream janitor to the mess.

        The remedy is to make the merge correct -- join on a key that is unique
        in at least one sub-frame (``i`` rather than ``v``), or reduce a
        sub-frame to the merge-key grain in its own wave script.  Core does not
        aggregate the explosion away after the fact: a reducer applied to a
        cartesian only puts a signature on the corpse.

        Severity is graduated because the guard is new and the configs are old:
        a cartesian WARNS by default (naming country, wave, table, keys and the
        exact phantom-row count) and is FATAL under ``LSMS_GRAIN_STRICT``, read
        through the SAME ``_grain_strict()`` predicate site 1 and site 2 use
        (merged with PR #614).  Reading the variable independently here was a
        latent divergence: a bare ``os.environ.get`` is truthy for ``"0"`` and
        ``"false"``, so ``LSMS_GRAIN_STRICT=0`` would have made site 4 fatal
        while sites 1-2 stayed in warn mode.  One lever, one reader.  Warning
        rather than raising keeps every currently-building country building --
        their behaviour is bit-for-bit what it was -- while making the
        fabrication impossible to miss.

        Note the lever is SHARED, so flipping it on in CI is gated on the whole
        of #323 being clean, not just this site's census.
        """
        keys = [k for k in merge_on if k in left.columns and k in right.columns]
        bad = self._cartesian_keys(left, right, keys)
        if bad is not None:
            # Phantom rows: what the cartesian emits (n*m) beyond what an
            # honest 1:m / m:1 join would have emitted (max(n, m)).
            phantom = int((bad['n'] * bad['m'] - bad[['n', 'm']].max(axis=1)).sum())
            example = bad.index[0]
            msg = (
                f"{self.name}/{request}: the `dfs:` merge of "
                f"'{lname}' ({len(left)} rows) with '{rname}' ({len(right)} rows) "
                f"on {keys} is a many-to-many CARTESIAN PRODUCT, not a join. "
                f"{len(bad)} key value(s) are duplicated in BOTH sub-frames "
                f"(e.g. {keys} = {example!r}, {bad['n'].iloc[0]} x "
                f"{bad['m'].iloc[0]} rows), MANUFACTURING {phantom} phantom rows "
                f"that exist in no survey. Both sub-frames are finer-grained than "
                f"the merge key. Fix by merging on a key that is unique in at "
                f"least one sub-frame (e.g. the household id `i` rather than the "
                f"cluster id `v`), or by reducing a sub-frame to the merge-key "
                f"grain before it is merged. Do NOT paper over it with an "
                f"aggregation afterwards. (GH #323 site 4; set "
                f"LSMS_GRAIN_STRICT=1 to make this fatal.)"
            )
            if _grain_strict():
                raise ValueError(msg)
            warnings.warn(msg)
        return pd.merge(left, right, on=merge_on, how=how)

    def _script_parquet_candidates(self, request: str) -> list[Path]:
        """Where a script-path wave parquet may be READ from: under
        ``data_root()`` only.

        GH #803: the in-tree ``{wave}/_/{table}.parquet`` is deliberately NOT
        a candidate.  It is only the *name* of the Makefile target (the
        ``../%/_/<table>.parquet`` pattern rules are written with in-tree
        names); the script that rule runs writes through ``to_parquet`` ->
        ``_resolve_data_path`` and lands under ``data_root()``.  A parquet
        there is served only if its launch stamp names the visit's current
        inputs (GH #2079, :meth:`_fresh_script_parquet`); a hashless one is
        refused and rebuilt.  Nothing inside ``countries_root()`` is an input.
        """
        return [
            data_root(self.country.name) / self.wave_folder / "_" / f"{request}.parquet",
        ]

    def _read_l2_wave_cache(self, request: str, cache_path: Path) -> pd.DataFrame | None:
        """The YAML-path L2-wave READ GATE: the parquet at *cache_path*, or None.

        ``None`` is every miss -- no parquet, ``LSMS_NO_CACHE`` set, a STALE
        content hash, a degraded build whose dropped source is readable again
        (GH #675), or a parquet that cannot be read -- and the caller then
        extracts from source.  A hit is the parquet exactly as stored.

        **MECHANISM, not content (GH #1040).**  Like the country tier's
        :meth:`Country._read_l2_country_cache` (GH #908) this grades a parquet
        an earlier build wrote and decides whether to serve it; it determines
        no byte of what a build writes, so it is listed in
        ``_build_registry._EXCLUDED_CALLABLES``.  It was closure text inside
        the tagged ``grab_data`` until #1040, so every edit to it moved every
        table's build fingerprint.  Anything that shapes a BUILD belongs in
        ``grab_data``, not here.

        Differs from the country gate on purpose: a hashless parquet grades
        ``legacy`` and is trusted once and STAMPED here (GH #809 changed the
        country tier only).  ``LSMS_NO_CACHE`` reads the same at both gates
        (:func:`_no_cache`, GH #1455): ``"0"`` does not bypass this one.
        """
        if cache_path.exists() and not _no_cache():
            # v0.8.0 content-hash staleness for the YAML-path L2-wave
            # parquet (same classification as L2-country; see
            # Country._read_l2_country_cache).  Stale -> miss: the caller
            # re-extracts from source.
            expected_wave_hash = self._input_hash(request)
            # GH #675: a wave parquet whose build dropped a sub-df it could
            # not read -- costing a declared column -- is a miss once its
            # source is readable again (heal); otherwise it is served, and
            # warned, below.  Graded BEFORE freshness: a stale parquet still
            # spends this key's one retry.
            wave_drops = read_parquet_build_drops(cache_path)
            degraded_verdict, _ = _degraded_cache_verdict(
                wave_drops, (self.country.name, request, self.year))
            if (cache_freshness(cache_path, expected_wave_hash) != "stale"
                    and degraded_verdict != "rebuild"):
                evidence = _wave_column_schema.WAVE_READ_EVIDENCE.get()
                inspect_metadata = None
                if (evidence is not None and expected_wave_hash is not None
                        and (evidence.country, evidence.table, evidence.wave)
                            == (self.country.name, request, self.year)):
                    def inspect_metadata(frame, metadata):
                        if (metadata.get(_CACHE_HASH_KEY) == expected_wave_hash.encode()
                                and _BUILD_DROPS_KEY not in metadata):
                            raw = metadata.get(_wave_column_schema.WAVE_KEY)
                            if _wave_column_schema.matches_wave_record(
                                    raw, frame, self.country.name, request, self.year):
                                evidence.frame = frame
                            elif raw is None:
                                evidence.opaque = frame
                df_cached, read_error, observed = _read_managed_parquet_cache(
                    cache_path, open_errors=(OSError,),
                    **({'inspect_metadata': inspect_metadata} if inspect_metadata is not None else {}))
                if read_error is not None and observed is not None:
                    _reject_unreadable_cache(cache_path, observed, read_error,
                                             require_removal=False)
                if df_cached is not None:
                    if (expected_wave_hash is not None
                            and read_parquet_cache_hash(cache_path) is None):
                        stamp_parquet_hash(cache_path, expected_wave_hash)
                    # GH #868: a report filed INSIDE this wave's build (a
                    # df_edit hook's reduce_to_agreed) can only be replayed
                    # from the stamp -- the hook did not run on this hit.
                    _replay_wave_stamp(cache_path, self.country.name, request, self.year)
                    # GH #675: carry the drop record to the country stamp.
                    _replay_build_drops(wave_drops, self.country.name, request)
                    # stacklevel=5 (_warn_degraded_serve -> this method ->
                    # grab_data -> its GH #1983 wave_scope wrapper -> its
                    # caller) names the frame the pre-#1040 stacklevel=3
                    # named from inside grab_data.
                    _warn_degraded_serve(self.country.name, request, wave_drops,
                                         cache_path, wave=self.year, stacklevel=5)
                    return df_cached
        return None

    def _fresh_script_parquet(self, request: str, candidates: list[Path]) -> tuple[Path | None, pd.DataFrame | None, bool]:
        """The script-path READ GATE: path/frame and whether Make must force.

        An unreadable old cache is rejected once; the fresh output is read
        strictly by grab_data. Returning the decoded hit avoids a second read,
        and its audits are replayed from the same opened file.
        A missing path sends ``grab_data`` to Make.  An existing candidate is
        served only if its ``lsms_wave_stamp`` -- written by the producer's
        ``to_parquet`` from the key its LAUNCHING parent computed
        (:func:`_wave_stamp_json`) -- names this visit's current
        :func:`_script_wave_key` (GH #2079, ruling 2026-12-20; it replaced
        #1281's seven Uganda crop leaves, which proved their own key).  A
        candidate without one (written before the upgrade, or by a run outside
        the library) or with another is refused: never served, never stamped
        (stamping on read would mask staleness, v0.8.0 CRITICAL-2), and Make is
        forced (``-B``) so an mtime skip cannot hand it back.  Where the country
        has no ``_/Makefile`` the refusal raises :class:`_UnbuildableScriptWave`
        instead, as the Wave route has nothing to rebuild with.  Under
        ``LSMS_NO_CACHE`` a candidate is served only once this process has run
        its build under the lever (the stamp's ``session``, or
        ``_WAVE_STAMP_BUILT``); a country with no ``_/Makefile`` is exempt
        (PR #2225, F1/F2).  A producer's own stale ``lsms_cache_hash``
        is refused the same way.  The GH #675 drop record is not consulted here.

        **MECHANISM, not content (GH #1040)** -- see
        :meth:`_read_l2_wave_cache`.  *candidates* is computed by the caller:
        which paths are candidates is build logic and stays fingerprinted.

        GH #1829: inside one public request that already ran this wave's
        script for its proven-empty check, that same owned output's path is
        returned first (:func:`_handed_wave_output`), with no frame, so
        ``grab_data`` decodes it itself and the builder does not run the
        script a second time.  This selects which invocation's bytes are read;
        the bytes are the script's own.
        """
        _WAVE_GATE_REFUSAL.set(None)
        handed = _handed_wave_output(self.country.name, request, candidates)
        if handed is not None:
            return handed
        expected_wave_hash = self._input_hash(request)
        deferred = _build_turns.deferred(_build_lock(self.country, request))
        owned = _OWNED_WAVE_SCOPE.get()
        if (owned is not None and owned.country is self.country and owned.table == request
                and self.wave_folder in owned.scripts and self.wave_folder not in owned.artifacts):
            # A peer can publish even after our exclusive eviction. The private
            # producer still needs its own output for the GH #1831 guard.
            deferred = "all"
        force = False
        causes = []
        for candidate in candidates:
            if candidate.exists():
                grade = cache_freshness(candidate, expected_wave_hash)
                if (deferred is not None and
                        (grade == "legacy" or (grade == "unverifiable" and
                                              read_parquet_cache_hash(candidate) is None)) and
                        (deferred == "all" or
                         not self.country._wave_file_is_current(candidate, request))):
                    # Another reader can still need the shared name. Force our
                    # own production exactly as if the path had been removed,
                    # including an owned leaf's private handoff (GH #1831).
                    force = True
                    causes.append(f"refused {candidate}: deferred wave cache eviction")
                    continue
                if grade == "stale":
                    # A producer's own stale key (Uganda crop): refuse, and
                    # force Make so an mtime skip cannot hand it back.
                    _refuse_unbuildable_wave(self, request, candidate,
                                             "its own lsms_cache_hash is stale")
                    force = True
                    causes.append(f"refused {candidate}: its own lsms_cache_hash is stale")
                    continue
                frame, error, observed, footer = _read_script_wave_parquet(
                    candidate, recover=True)
                if error is not None:
                    if observed is not None:
                        lock = _build_lock(self.country, request)
                        with _build_turns.repair_lock(lock, self.wave_folder, exclusive=True):
                            _reject_unreadable_cache(candidate, observed, error)
                        force = True
                        causes.append(f"refused {candidate}: it is unreadable")
                    continue
                refused = _wave_stamp_refusal(footer, self, request, expected_wave_hash,
                                              path=candidate)
                if refused is not None:
                    # GH #2079: never serve, never re-stamp; rebuild with -B.
                    _refuse_unbuildable_wave(self, request, candidate, refused)
                    force = True
                    causes.append(f"refused {candidate}: {refused}")
                    continue
                _replay_wave_stamp(candidate, self.country.name, request, self.year,
                                   footer=footer, physical_rows=len(frame))
                return candidate, frame, force
        # PR #2225 round-2 review, N1: say why the build grab_data is about to force,
        # for the failure note (_build_wave_script_target).  grab_data also
        # forces for a GH #803 artefact at the Make target name.
        target = self.file_path / "_" / f"{request}.parquet"
        if target.exists():
            causes.append(f"an in-tree file sits at the Make target name {target} (GH #803)")
        if causes:
            _WAVE_GATE_REFUSAL.set((os.path.abspath(target), "; ".join(causes)))
        return None, None, force

    @build_transform()  # body is build-path: check_adding_t, >1e99 sentinel, dfs merge, map_index (#522)
    @_missing_codes.wave_scope  # GH #1983: label this wave's source reads
    def grab_data(self, request: str, *, _with_origin: bool = False
                  ) -> pd.DataFrame | tuple[pd.DataFrame, str | _OwnedWaveArtifact]:
        '''
        get data from the data file
        Input:
            request: str, the request data name (e.g. 'cluster_features', 'household_roster', 'food_acquired', 'interview_date')
        Output:
            df: pd.DataFrame, the data requested

        ``_with_origin`` is private producer plumbing for the actual getters.
        It returns (frame, origin) without adding public DataFrame attributes.
        Origin describes the route that supplied this result, not whether its
        cache path still exists (GH #1078; task ledger sections 2 and 4).
        A scoped owned origin also carries the actual descriptor identity
        needed to compare logical siblings after worker relay.
        '''
        def result(frame, origin):
            return (frame, origin) if _with_origin else frame

        date_request = _datetime_parse._STRICT_DATE_REQUEST.get()
        malawi_month_wave = (_date_strict()
                             and (self.country.name, request, self.year) == _MALAWI_CROP_MONTH)
        malawi_month_selected = malawi_month_wave and (
            date_request is None or (date_request.country, date_request.table) != _MALAWI_CROP_MONTH[:2]
            or self.year in date_request.waves)

        def missing_wave():
            if malawi_month_selected:
                raise DatetimeParseError(
                    "Malawi/crop_production/2016-17: no completed physical Wave MONTH producer.")
            return result(pd.DataFrame(), 'missing')

        if malawi_month_wave and not _malawi_crop_month_owner(self):
            return missing_wave()
        if request not in self.data_scheme:
            warnings.warn(f"Data scheme does not contain {request} for {self.name}")
            return missing_wave()
        data_info = self.resources.get(request, None)
        origin = 'memory'
        owned_artifact = None

        # --- L2-wave cache check (YAML-path only) ---
        # Script-path tables (data_info is None) already get L2-wave parquets
        # from their _/<table>.py scripts via local_tools.to_parquet().  The
        # YAML path returns in-memory DataFrames without writing, so every
        # per-wave iterator (e.g. Country._market_lookup) pays the full
        # df_data_grabber cost on every call.  Cache the extracted+formatted
        # wave frame the first time it's produced.  Stored pre-transform:
        # categorical mapping, kinship expansion, and _finalize_result all
        # run downstream on every read.  Staleness semantics match L2-country
        # (see CLAUDE.md "Cache Behavior"): no automatic invalidation; force
        # a rebuild with LSMS_NO_CACHE=1 or by deleting the parquet.
        cache_path = None
        started_hash = None
        observation = _wave_column_schema.NO_CACHE_WAVE.get()
        recovery = _wave_column_schema.LOCAL_SHOCK_WAVE.get()
        scope_matches = recovery is not None and recovery[0] is self and recovery[1] == request
        recover_only = scope_matches and recovery[2] is not None
        collect_opaque = scope_matches and recovery[2] is None
        observe_only = (recover_only or (observation is not None and observation[0] is self
                                        and observation[1] == request and _no_cache()))
        if data_info:
            cache_path = (data_root(self.country.name) / self.year / '_'
                          / f'{request}.parquet')
            # The L2-wave READ GATE lives in its own method, excluded from the
            # build fingerprint (GH #1040): it decides WHETHER to serve the
            # parquet an earlier build wrote, never what a build writes.  A
            # hit is returned as stored -- no map_index, no t filter, no write.
            evidence = (_wave_column_schema.WaveReadEvidence(
                self.country.name, request, self.year) if _with_origin else None)
            token = _wave_column_schema.WAVE_READ_EVIDENCE.set(evidence) if evidence is not None else None
            try:
                df_cached = None if recover_only else self._read_l2_wave_cache(request, cache_path)
            finally:
                if token is not None:
                    _wave_column_schema.WAVE_READ_EVIDENCE.reset(token)
            if df_cached is not None:
                if evidence is not None and evidence.frame is df_cached:
                    origin = _wave_column_schema.DirectYAMLSchemaOrigin('parquet')
                elif collect_opaque and evidence is not None and evidence.opaque is df_cached:
                    origin = _wave_column_schema.OpaqueCurrentYAMLOrigin('parquet')
                else:
                    origin = 'parquet'
                return result(df_cached, origin)
            if observe_only:
                # No Wave parquet is published. A failure to bind the extra
                # proof must not turn the old row-only route into a refusal.
                try:
                    started_hash = _STOCK_WAVE_INPUT_HASH(self, request)
                    build_data_info = self.resources.get(request)
                except OSError:
                    started_hash = None
                else:
                    if started_hash is not None and build_data_info:
                        data_info = build_data_info
                    else:
                        started_hash = None
                if recover_only and started_hash != recovery[2]:
                    return missing_wave()  # no new proof after changed admission
            elif not _no_cache():
                # #1831: bind an ordinary YAML miss to its starting inputs.
                # The block used to select the route predates this snapshot;
                # reread it so an older block cannot build under a newer hash.
                started_hash = self._input_hash(request)
                try:
                    build_resources = self.resources
                except FileNotFoundError as exc:
                    raise WaveInputGenerationError(
                        f"{self.name}/{request}: YAML disappeared while binding "
                        "inputs before Wave build; refusing to publish its cache"
                    ) from exc
                data_info = build_resources.get(request, None)
                if started_hash is None or not data_info:
                    raise WaveInputGenerationError(
                        f"{self.name}/{request}: could not bind YAML inputs "
                        "before Wave build; refusing to publish its cache")

        if recover_only and not data_info:
            return missing_wave()  # do not enter a script or Make under the replay scope

        def check_adding_t(df):
            index_list = df.index.names
            if 't' not in index_list:
                if 't' not in df.columns:
                    df['t'] = self.year
                final_index = ['t'] + index_list
                df = df.reset_index().set_index(final_index)
            return df

        def get_data(data_info_dic, mapping_info):
            convert_cat = (data_info_dic.get('converted_categoricals') is None)
            df_edit_function = mapping_info.pop('df_edit')
            datetime_specs = mapping_info.pop('datetime_specs', None)
            # When multiple files are listed, allow missing columns (filled with NaN)
            multiple_files = len(mapping_info) > 1
            dfs = []
            for file, mappings in mapping_info.items():
                data_path = self.file_path / "Data" / file
                candidates: list[str] = []

                try:
                    candidates.append(os.path.relpath(data_path, Path.cwd()))
                except ValueError:
                    pass

                try:
                    dvc_root = self.file_path.parents[1]
                    relative_path = data_path.relative_to(dvc_root)
                    candidates.append(str(relative_path))
                except ValueError:
                    pass

                candidates.append(str(data_path))

                last_error: Exception | None = None
                for candidate in dict.fromkeys(candidates):
                    try:
                        df = df_data_grabber(candidate, mappings['idxvars'], **mappings['myvars'], convert_categoricals=convert_cat, missing_ok=multiple_files, **({key: mappings[key] for key in ('stata_missing_map',) if key in mappings}))
                        break
                    except (FileNotFoundError, PathMissingError) as error:
                        last_error = error
                        continue
                else:
                    if last_error is not None:
                        raise last_error
                    raise FileNotFoundError(f"Unable to locate data file for {file} in {self.file_path}")
                df = check_adding_t(df)
                # Oddity with large number for missing code.
                # Some Stata files use a huge sentinel like 1.7e100 to mark
                # missing.  Detect and replace with NaN.  Wrap in errstate to
                # suppress numpy's cast warning on the >1e99 comparison.
                with np.errstate(over='ignore'):
                    na = df.select_dtypes(exclude=['object', 'datetime64[ns]', 'category']).max().max()
                    if pd.notna(na) and float(na) > 1e99:
                        warnings.warn(f"Large number used for missing?  Replacing {na} with NaN.")
                        df = df.replace(na, np.nan)
                dfs.append(df)
            df = pd.concat(dfs, axis=0, sort=False)
            # GH #1045: parse declared calendar columns HERE, in the wave, where
            # the source's format is known -- and before the df_edit hook, which
            # may rank or compare them (Mali 2014-15 builds `visit` from Int_t).
            df = apply_datetime_specs(df, datetime_specs, country=self.country.name,
                                      table=request, wave=self.year)

            if df_edit_function:
                # GH #868: name the cell for a reducer the hook calls, so its
                # grain report files under the key the cache writer stamps.
                with build_context(self.country.name, request, self.year):
                    df = df_edit_function(df)

            return df

        if data_info:
            from .build_transforms import _input_lineage, _output_inputs
            output_inputs = _output_inputs(data_info.get('output_inputs', {}))
            # Vertical Merge dfs
            if data_info.get('dfs'):
                merge_dfs = []
                merged_names: list[str] = []
                # A dropped sub-df takes every column it was the sole supplier
                # of with it.  Record the drops so the post-merge check below
                # can tell whether that cost a REQUIRED declared column.
                config_bugs: list[tuple[str, Any, Exception, str]] = []
                # GH #675: EVERY drop, with the columns that sub-df would have
                # supplied, is recorded in the parquet this build writes -- the
                # content hash cannot tell a degraded build from a complete one.
                dropped: list[dict[str, Any]] = []
                input_lineage = {}
                _forget_wave_build_drops(self.country.name, request, self.year)
                # GH #1063: the merge keys in a FIXED order -- 't' first, then
                # the declared `merge_on` order.  This used to be
                # `list(set('t').union(merge_on))`, whose iteration order
                # follows PYTHONHASHSEED (string hashing is randomised per
                # process).  An `outer` merge sorts its result
                # lexicographically by the keys IN THE ORDER GIVEN, so with
                # two or more non-`t` keys (the EHCVM rosters' [v, i]) every
                # process drew one of two row orders at random -- same values,
                # same index set, different order between any two builds.
                merge_on = list(dict.fromkeys(['t', *data_info.get('merge_on')]))
                # `merge_how:` (GH #323) picks the join type for this block.
                # Defaults to the historical 'outer', so every existing `dfs:`
                # block is unchanged.  Declare `merge_how: left` where the
                # PRIMARY sub-df is authoritative for which rows exist and the
                # others are strict enrichments -- e.g. a cover page that
                # defines the household roster joined to a geovariable file
                # that also carries households the cover does not.  Under
                # `outer` those orphans arrive with a null value in every index
                # level the cover owned.
                #
                # What happens to them next, MEASURED rather than assumed
                # (Ethiopia 2013-14, geo file has 25 households the cover page
                # does not): the wave frame is 5,287 rows under `outer` vs
                # 5,262 under `left`, and 25 of those rows carry a null `v`.
                # The downstream cluster-grain collapse then DELETES them --
                # `groupby` drops null keys -- so the delivered table is 433
                # clusters with identical values (sum Latitude 4070.3702)
                # EITHER WAY.  An earlier version of this comment said the
                # orphans "collapse together into one phantom null-keyed row";
                # they do not survive to the delivered table at all.
                #
                # So `merge_how: left` is not a data fix.  It is worth
                # declaring because (a) it stops manufacturing null-keyed rows
                # for site 1 to delete, and (b) it keeps the dtype the merge
                # would otherwise widen (Ethiopia 2013-14 `District` stays
                # int8 under `left`, becomes float64 under `outer`).  Its cost
                # is a lost signal: under `outer` the site-1 grain report told
                # you those 25 geo households had no cover page; `left` drops
                # them silently.
                merge_how = data_info.get('merge_how', 'outer')
                df_edit_function = self.formatting_functions.get(request)
                idxvars_list = list(dict.fromkeys(data_info.get('final_index')))
                dfs_list = data_info.get('dfs')
                for idx, i in enumerate(dfs_list):
                    sub_data_info = data_info.get(i)
                    sub_mapping_details = self.column_mapping(i, sub_data_info)
                    try:
                        sub_df = get_data(sub_data_info, sub_mapping_details)
                        merge_dfs.append(sub_df.reset_index())
                        merged_names.append(i)
                    except (FileNotFoundError, PathMissingError, DvcException,
                            KeyError, NoCredentialsError, EndpointConnectionError,
                            ConnectionError, TimeoutError, ConnectTimeoutError,
                            ReadTimeoutError, ConnectionClosedError) as exc:
                        if idx == 0:
                            # The primary sub-df is required; re-raise
                            raise
                        # Secondary sub-dfs (e.g. geo files) are optional.
                        # ``KeyError`` covers the case where the source file
                        # exists but lacks the requested columns -- e.g. a
                        # df_geo whose YAML asks for ``lat_dd_mod``/``lon_dd_mod``
                        # that the file doesn't carry (or carries under a
                        # different casing/name).  df_data_grabber raises
                        # ``KeyError`` for a missing column when ``missing_ok``
                        # is False, and a single-file sub-df gets
                        # ``missing_ok=False``.  Treat it like a missing file:
                        # drop the optional sub-df rather than abort the whole
                        # cluster_features table and lose the Region/District
                        # that the primary df_main provides.  GH #515.
                        #
                        # BUT (GH #323): "proceed without it" quietly serves the
                        # table with every column that sub-df alone supplied
                        # 100% ABSENT.  Where such a column is declared REQUIRED
                        # in data_scheme.yml that is silently WRONG, not merely
                        # silently incomplete, and a warning does not prevent it.
                        # Two very different things land in this handler and only
                        # one of them is a bug an author can fix:
                        #
                        #   KeyError -- the file LOADED but does not carry the
                        #     column the YAML asked for.  A CONFIG bug (typo,
                        #     wrong casing, renamed variable); 100% reproducible;
                        #     fixed by editing data_info.yml.  Ethiopia's
                        #     cluster_features asked for `lat_dd_mod` where the
                        #     file has `LAT_DD_MOD`, the KeyError was swallowed
                        #     here, and Latitude/Longitude vanished behind a
                        #     warning nobody read.  This kind may escalate.
                        #
                        #   FileNotFoundError / PathMissingError / DvcException
                        #     -- the file is not AVAILABLE in this environment.
                        #     No config edit fixes that; absorbing it is exactly
                        #     why the GH #515 fallback exists, and hard-failing
                        #     would break every legitimate partial-data checkout.
                        #     Stay soft.
                        #
                        # Whether a config bug ACTUALLY costs a required column
                        # is judged after the merge -- a sibling sub-df may
                        # supply the same column, in which case the drop is free.
                        #
                        # GH #675 adds a third: a non-KeyError failure where the
                        # `file:` names NO source -- no file on disk and no
                        # `.dvc` sidecar.  That is a typo'd path, i.e. a CONFIG
                        # bug like the KeyError, not an unavailable source, and
                        # it is classified (and escalates) the same way.
                        sub_file = sub_data_info.get('file', i)
                        rec = _drop_record(
                            self.year, i, exc,
                            [self.file_path / "Data" / str(f)
                             for f in sub_mapping_details if f != 'df_edit']
                            or [self.file_path / "Data" / str(sub_file)],
                            sub_data_info.get('myvars'))
                        if rec["kind"] == "config":
                            config_bugs.append((i, sub_file, exc, rec["cause"]))
                        dropped.append(rec)
                        # Explicit lineage includes index-level providers too;
                        # legacy direct-missing fields still use myvars only.
                        for name in (set(sub_data_info.get('idxvars') or {})
                                     | set(sub_data_info.get('myvars') or {})):
                            input_lineage.setdefault(name, {})[i] = {name}
                        if rec["cause"] == "no-such-source":
                            warnings.warn(
                                f"{self.name}/{request}: no such source for "
                                f"sub-df '{i}': check the file: path "
                                f"'{sub_file}' in this wave's data_info.yml -- "
                                f"there is no file at {rec['file']} and no .dvc "
                                f"sidecar beside it, so this is a config bug, "
                                f"not an unavailable source; proceeding without "
                                f"it (GH #675). ({exc})"
                            )
                        else:
                            warnings.warn(
                                f"{self.name}/{request}: could not load "
                                f"sub-df '{i}' (file: {sub_file}); "
                                f"proceeding without it. ({exc})"
                            )
                if not merge_dfs:
                    warnings.warn(f"No data loaded for {request} in {self.name}")
                    df = pd.DataFrame()
                elif len(merge_dfs) == 1:
                    df = merge_dfs[0]
                    # Use only the index columns that are present
                    available_idx = [c for c in idxvars_list if c in df.columns]
                    df = df.set_index(available_idx)
                else:
                    df = self._merge_subframes(
                        merge_dfs[0], merge_dfs[1], merge_on, request,
                        merged_names[0], merged_names[1], how=merge_how)
                    if len(merge_dfs) > 2:
                        for i in range(2, len(merge_dfs)):
                            df = self._merge_subframes(
                                df, merge_dfs[i], merge_on, request,
                                '+'.join(merged_names[:i]), merged_names[i],
                                how=merge_how)
                    df = df.set_index(idxvars_list)

                # Apply any `derived:` transformers declared in the YAML.  These
                # run on the merged-and-indexed frame, before the per-request
                # Python hook, so they see the full multi-source result and
                # anything the hook does afterwards builds on the derived
                # columns.  See transformations.apply_derived for the contract.
                derived_spec = data_info.get('derived')
                if derived_spec:
                    from .transformations import apply_derived
                    df = apply_derived(df, derived_spec, _lineage=input_lineage)
                # Snapshot all final-hook/direct declarations together: their
                # order does not invent a chain. Self-input reads pre-hook data.
                input_lineage.update({
                    output: _input_lineage(inputs, input_lineage)
                    for output, inputs in output_inputs.items()})
                # `drop:` removes the temporary columns that existed only to
                # feed the `derived:` transformers.  Listed columns that aren't
                # present are silently skipped so YAML authors don't have to
                # keep the list in lock-step with conditional transformers.
                drop_cols = data_info.get('drop') or []
                if drop_cols:
                    df = df.drop(columns=[c for c in drop_cols if c in df.columns])
                if df_edit_function:
                    # GH #868: see the same wrap in get_data above.
                    with build_context(self.country.name, request, self.year):
                        df = df_edit_function(df)

                # GH #323/#515: did a swallowed KeyError cost a REQUIRED column?
                # Judged HERE -- after the merge, after `derived:`, after
                # `drop:` and after the per-request Python hook -- so that
                # "present" means the same thing it means to this guard's
                # country-level twin, ``_assert_built_required_columns``, which
                # deliberately runs post-``_finalize_result``.  Two guards that
                # judge presence at different moments will eventually disagree,
                # which is the same trap the shared ``_required_scheme_columns``
                # was factored out to avoid.  Concretely, a required column
                # supplied by a `derived:` transformer or by the wave's own
                # ``df_edit`` hook must NOT be reported absent (review finding
                # 4 on PR #627; latent when written, not latent forever).
                #
                # A column a SIBLING sub-df also supplies likewise does not fire
                # a false alarm.  Only the config-bug drops (a KeyError, or --
                # GH #675 -- a `file:` naming no source at all) can escalate;
                # an unavailable file stays soft.  Prose is not enforcement.
                if config_bugs and isinstance(df, pd.DataFrame):
                    have = set(map(str, df.columns)) | {
                        str(n) for n in df.index.names if n is not None}
                    missing = sorted(
                        set(self._required_scheme_columns(request)) - have)
                    if missing:
                        first_exc = config_bugs[0][2]
                        no_source = [(n, f) for n, f, _, c in config_bugs
                                     if c == "no-such-source"]
                        if no_source:
                            names = ', '.join(
                                f"'{n}' (file: {f})" for n, f in no_source)
                            raise RuntimeError(
                                f"{self.name}/{request}: no such source for "
                                f"sub-df(s) {names}: check the file: path in this "
                                f"wave's data_info.yml -- no file exists there and "
                                f"no .dvc sidecar beside it, so this is a config "
                                f"bug, not an unavailable source.  Dropping the "
                                f"sub-df would leave required declared column(s) "
                                f"{missing} ENTIRELY ABSENT from '{request}' "
                                f"(GH #675, #323/#515). First error: {first_exc!r}"
                            ) from first_exc
                        names = ', '.join(
                            f"'{n}' (file: {f})" for n, f, _, _ in config_bugs)
                        raise RuntimeError(
                            f"{self.name}/{request}: sub-df(s) {names} loaded but "
                            f"do NOT carry the column(s) the YAML asks for, leaving "
                            f"required declared column(s) {missing} ENTIRELY ABSENT "
                            f"from '{request}'. Serving the table without them would "
                            f"be silently wrong. Fix the source column names in this "
                            f"wave's data_info.yml -- that is the fix in every case "
                            f"seen so far (Ethiopia, Niger and Nigeria were all a "
                            f"casing mismatch or a wrong key, with the data sitting "
                            f"in the file or in a sibling file). Only if the column "
                            f"is genuinely unavailable, mark it `optional: true` in "
                            f"the country's data_scheme.yml -- but note that file is "
                            f"COUNTRY-grain, so doing so disarms this check for the "
                            f"column in EVERY wave of {self.country.name}, not just "
                            f"this one (GH #323/#515). First error: {first_exc!r}"
                        ) from first_exc

                # GH #675: file each drop with the declared columns it cost,
                # judged at the same moment as the guard above.  An
                # UNAVAILABLE-source drop that costs one (required or
                # optional) is a DEGRADED build: stamped into the parquet so a
                # warm read can tell.
                if dropped:
                    _file_wave_drops(
                        self.country.name, request, dropped, df,
                        ((self.country.resources or {}).get('Data Scheme')
                         or {}).get(request), input_lineage={
                             output: input_lineage.get(output, {})
                             for output in dict.fromkeys([
                                 *(derived_spec or {}), *output_inputs])})

            else:
                mapping_details = self.column_mapping(request, data_info)
                df = get_data(data_info, mapping_details)

        else:
            # The reason why not just simply run the python file is some
            # python files have dependencies.
            logger.info("Attempting to generate using Makefile...")
            #cluster features in the old makefile is called 'other_features'
            # if request =='cluster_features': request = 'other_features'
            # GH #803: ``make_target_intree`` is the Makefile target NAME
            # (the ``../%/_/<table>.parquet`` pattern rules use in-tree
            # names) -- it is never read.  The only read location is under
            # data_root() (see _script_parquet_candidates).  A file that
            # actually exists at the in-tree name is an artefact of the
            # write-side .pth trap: it is reported, and it makes Make's own
            # timestamp check lie (the target looks up to date), so Make is
            # then forced with -B.
            make_target_intree = self.file_path / "_" / f"{request}.parquet"
            candidates = self._script_parquet_candidates(request)
            intree_artefact = make_target_intree.exists()
            if intree_artefact:
                _warn_intree_parquet_artefact(make_target_intree, self.name, request)

            # Check if the parquet already exists before invoking Make: the
            # script-path READ GATE, in its own method and excluded from the
            # build fingerprint (GH #1040).  Which paths are candidates is
            # still decided here (_script_parquet_candidates is build logic).
            with ExitStack() as held:
                scope = _OWNED_WAVE_SCOPE.get()
                parquet_fn, opened = ((None, None) if scope is None or intree_artefact
                                      else scope.open_ordinary_sibling(self, request, held))
                df = None
                if opened is None:
                    parquet_fn, df, unreadable_cache = self._fresh_script_parquet(request, candidates)
                if parquet_fn is None:
                    # Crosswalk publishers are offline; leave the script path alone.
                    if request in JSON_CACHE_METHODS:
                        return result(pd.DataFrame(), 'missing')
                    makefile_path = self.file_path.parent / '_' / 'Makefile'
                    if not makefile_path.exists():
                        pending = _PENDING_WAVE_FALLBACK.get()
                        message = (f"Makefile not found in {makefile_path.parent}. "
                                   "Unable to generate required data.")
                        if (pending is not None and pending.wave is self and pending.table == request
                                and os.path.isfile(make_target_intree.with_suffix(".py"))):
                            pending.deferred_warning = message
                            logger.debug("No Makefile for %s/%s. Wave script fallback available.",
                                         self.name, request)
                        else:
                            warnings.warn(message)
                        return missing_wave()
                    cwd_path = self.file_path.parent / '_'
                    relative_parquet_path = make_target_intree.relative_to(cwd_path.parent)
                    script = make_target_intree.with_suffix('.py')
                    held.enter_context(_launch_wave_stamp(self, request))  # GH #2079
                    if (scope is not None and candidates and not intree_artefact
                            and self.wave_folder not in scope.artifacts
                            and scope.admits(self, request, script)):
                        retained = scope.slots.get(self.wave_folder)
                        if retained is None:
                            public = candidates[0]
                            public.parent.mkdir(parents=True, exist_ok=True)
                            retained = Path(held.enter_context(tempfile.TemporaryDirectory(
                                prefix=_WAVE_HANDOFF_PREFIX, dir=public.parent.absolute()))) / public.name
                        _run_retained_wave_leaf(script, retained)
                        scope.record(self, retained)
                        if retained in scope.retained:
                            parquet_fn = retained
                    else:
                        # #803/#964/#968: keep Make, force and interpreter policy
                        # on every path without positive independent-leaf authority.
                        _build_wave_script_target(cwd_path, relative_parquet_path,
                                                  force=intree_artefact or unreadable_cache)
                        logger.info(f"Makefile executed successfully for {self.name}. Rechecking for parquet file...")
                    if parquet_fn is None:
                        for candidate in candidates:
                            if candidate.exists():
                                parquet_fn = candidate
                                break

                if parquet_fn is None:
                    logger.warning(f"Parquet file for {request} still missing after running Makefile.")
                    return missing_wave()

                if df is None:
                    # The descriptor used by the actual decoder is the receipt.
                    parquet_file = opened or held.enter_context(open(parquet_fn, 'rb'))
                    df, _ = _read_parquet_with_index_policy(parquet_file)
                    if scope is not None:
                        owned_artifact = scope.consumed(self, request, parquet_fn, parquet_file)
                    footer = _CountryCacheFooter(parquet_file)
                    _require_wave_stamp(self, request, parquet_fn, footer)  # GH #2079
                    _replay_wave_stamp(parquet_fn, self.country.name, request,
                                       self.year, footer=footer, physical_rows=len(df))
                origin = 'parquet'
            # Never stamp a script parquet merely because we read it.
            # That would mask staleness and can defeat Make's timestamp
            # rebuild (v0.8.0 CRITICAL-2). The Country descent evicts
            # hashless Wave caches. An opted-in producer such as Uganda
            # crop records its own input key at write time instead.

        if isinstance(df, pd.DataFrame):
            df = map_index(df)

        # Only a nonempty, well-formed owned physical frame can prove the
        # missing opposite slice. Validate BEFORE check_adding_t could mint t.
        if owned_artifact is not None and scope.valid_physical_frame(self, df):
            origin = owned_artifact
        if not data_info:
            df = _physical_household_keys(df, self.country, request, self.year, self.wave_folder)
        df = check_adding_t(df)
        df = _select_wave_rows(df, self.year)
        if malawi_month_selected and df.empty:
            return missing_wave()
        if isinstance(origin, _OwnedWaveArtifact) and df.empty:
            logical = _logical_folder_visits(self.country, self.wave_folder)
            if len(logical) != 2 or self.year not in logical:
                origin = 'parquet'  # only a declared opposite (a two-visit folder)

        # Check even empty YAML results: Country can certify a completed
        # Wave without a Wave artifact. Keep refusal outside the write-error
        # handler, and stamp only the captured generation after this check.
        if started_hash is not None:
            try:
                current_hash = (_STOCK_WAVE_INPUT_HASH(self, request) if observe_only
                                else self._input_hash(request))
                stable = current_hash == started_hash
            except OSError:
                if not observe_only:
                    raise
                stable = False
            if not stable:
                if not observe_only:
                    raise WaveInputGenerationError(
                        f"{self.name}/{request}: inputs changed during Wave build; "
                        "refusing to publish its cache")
                started_hash = None  # the Country key has its own publication guard

        if (started_hash is not None and (observe_only or not _no_cache())
                and isinstance(self, Wave) and isinstance(df, pd.DataFrame)
                and (observe_only or not len(df))
                and not _wave_build_drops(self.country.name, request, self.year)):
            origin = (_wave_column_schema.DirectYAMLEmptySchemaOrigin('memory') if not len(df)
                      else _wave_column_schema.DirectYAMLSchemaOrigin('memory'))

        # --- L2-wave cache write (YAML-path only) ---
        # See the matching read at the top of this method for rationale.
        # Write failures warn but don't propagate — the caller gets a
        # correct DataFrame either way.
        if (started_hash is not None
                and not observe_only
                and not _no_cache()
                and isinstance(df, pd.DataFrame)
                and not df.empty):
            try:
                cache_path.parent.mkdir(parents=True, exist_ok=True)
                # GH #868: carry the reports this wave's build filed (a
                # df_edit hook's reduce_to_agreed) with the wave parquet, so
                # a country rebuild from warm wave parquets -- where the hook
                # does not run -- still stamps them into the country parquet.
                wave_drops = _wave_build_drops(self.country.name, request, self.year)
                # Only actual Wave emissions, not external adapters calling
                # this method unbound, can create per-producer evidence.
                columns = (_wave_column_schema.wave_record(df, self.country.name, request, self.year)
                           if isinstance(self, Wave) and not wave_drops else None)
                df = to_parquet(df, cache_path, absolute_path=True,
                                cache_hash=started_hash,
                                grain_audit=_wave_grain_audit(
                                    self.country.name, request, self.year),
                                datetime_audit=wave_datetime_audit(
                                    self.country.name, request, self.year),
                                build_drops=wave_drops,
                                **({'_yaml_wave_columns': columns} if columns is not None else {}))
                origin = (_wave_column_schema.DirectYAMLSchemaOrigin('materialized')
                          if columns is not None else 'materialized')
                _mark_degraded_written(
                    (self.country.name, request, self.year), wave_drops)
            except (OSError, ValueError, ArrowInvalid) as exc:
                # Disk full / permission denied / parquet serialization
                # failure -> warn and continue with the in-memory df.
                # Programmer bugs propagate.
                warnings.warn(
                    f'L2-wave cache write failed for '
                    f'{self.country.name}/{self.year}/{request}: {exc}'
                )

        return result(df, origin)

    # This cluster_features method is explicitly defined because additional processing is required after calling grab_data.
    # GH #871: tagged so SITE 2 is in a fingerprint.  Measured before this tag:
    # `_collapse_to_cluster_grain` appeared in NO table's
    # build_transforms_fingerprint, so a Site-2-only edit would have served stale
    # composites out of the warm L2 parquets indefinitely (and a revert-check
    # could not have worked).  Scoped to `cluster_features`, the only table this
    # method builds, so the coupling is explicit rather than incidental to
    # Site 1's all-tables tag.
    @build_transform(tables=['cluster_features'])
    def cluster_features(self, *, _with_origin: bool = False) -> pd.DataFrame | tuple[pd.DataFrame, str]:
        if _with_origin:
            df, origin = self.grab_data('cluster_features', _with_origin=True)
        else:
            df = self.grab_data('cluster_features')
        # Some countries declare ``i: <HHID>`` in cluster_features
        # ``idxvars`` so the YAML can merge a household-level df_geo
        # for GPS.  The result then has HH grain (one row per
        # household) instead of the canonical ``(t, v)`` cluster
        # grain documented in ``data_scheme.yml``, so it has to be
        # projected back onto ``(t, v)``.  GH #161.
        #
        # GH #323 SITE 2.  That projection used to be justified by a
        # PROSE comment -- "Region/Rural/District are invariant within
        # a cluster by construction of the LSMS-ISA sampling design" --
        # and prose is not enforcement.  The claim is FALSE wherever a
        # cluster code is unique only *within* a district: two real
        # clusters then merge, and the collapse keeps one district's
        # Region and silently discards the other's.  That is WRONG data,
        # not merely lost data.  The invariant is now CHECKED rather than
        # asserted -- see ``_collapse_to_cluster_grain``.
        if 'i' in df.index.names:
            keep_levels = [lvl for lvl in df.index.names if lvl != 'i']
            df = _collapse_to_cluster_grain(
                df, keep_levels,
                country=getattr(self.country, 'name', None), wave=self.year,
            )
        # ``i`` may also leak in as a *column* when df_geo's idxvars
        # include it (the merge step turns the duplicate into a column).
        # Drop it: cluster_features is keyed on ``(t, v)``, the
        # household identifier has no place in the result.  GH #161.
        #
        # GH #323: NOTE WHAT THIS LINE ACTUALLY DOES.  When ``i`` is a COLUMN the
        # frame is still HOUSEHOLD grain -- it just doesn't look like it, because
        # the index is already ``(t, v)`` with one duplicate tuple per household.
        # Dropping ``i`` LAUNDERS that: an honest household-grain table becomes a
        # cluster-grain table with unexplained duplicates, which
        # ``_normalize_dataframe_index`` (Site 1) then collapses.  So this is
        # Site 2's twin, and the ONLY reason it is not silent is that Site 1's
        # audit happens to catch the wreckage downstream (Uganda's seven
        # ``i``-as-column waves: 9,890 rows destroyed, 934 deleted on a NaN key --
        # all of it reported by #614, none of it by the audit above).
        #
        # It is deliberately NOT rerouted through ``_collapse_to_cluster_grain``
        # here, because it does not need to be: Site 1 collapses these frames with
        # the same selector and audits them with the same instrument, so the loss is
        # reported either way.  (Before the GPS ``.mean()`` was retired this
        # asymmetry also silently decided whether a country's cluster coordinates
        # came out a CENTROID or ONE HOUSEHOLD'S FIX -- on nothing more principled
        # than whether its YAML put ``i`` in ``idxvars`` or left it in a merge
        # block.  That incoherence was one of the arguments that retired the
        # ``.mean()``; with core no longer aggregating anywhere, both paths now
        # agree.)
        if 'i' in df.columns:
            df = df.drop(columns='i')
        # if cluster_feature data is from old other_features.parquet file, region is called 'm' so we need to rename it
        if 'm' in df.index.names:
            df = df.reset_index(level = 'm').rename(columns = {'m':'Region'})
        if 'm' in df.columns:
            df = df.rename(columns = {'m':'Region'})
        return (df, origin) if _with_origin else df
    
    # GH #1455 (ruling @ligon, 2026-11-04): no reducer here, on any route.  A
    # frame built in memory -- historically any non-empty `LSMS_NO_CACHE` value, or an
    # L2-wave write that failed -- used to go through a `groupby(index).agg` that lost every column it did
    # not name (`Derivation`), turned NaN into 0 (`sum`, min_count=0) and deleted
    # NaN keys, and the country tier then wrote that frame stamped with the
    # current hash, so it graded `fresh` and every later read served it.  A
    # duplicate key is `_normalize_dataframe_index`'s to audit, as it is for a
    # materialized frame.  Kept as a tagged method so that removing the reducer
    # moves the `food_acquired` fingerprint, which is what heals a degraded parquet
    # already on disk (GH #1078).
    @build_transform(tables=['food_acquired'])
    def food_acquired(self, *, _with_origin: bool = False) -> pd.DataFrame | tuple[pd.DataFrame, str]:
        return self.grab_data('food_acquired', _with_origin=_with_origin)


# Bind the exact built-ins, not the live classes a caller can override.
# The normal assembler captures the returned, normalized frame, not the
# pre-wrapper Wave footer. Food keeps its separate direct-empty proof.
_STOCK_EXPLICIT_YAML_WRAPPERS = {
    'cluster_features': Wave.cluster_features,
    'food_acquired': Wave.food_acquired,
}
_STOCK_EXPLICIT_YAML_TABLES = frozenset(_STOCK_EXPLICIT_YAML_WRAPPERS)
_STOCK_EXPLICIT_YAML_GRABBER = Wave.grab_data
_STOCK_DYNAMIC_YAML_GETATTR = Wave.__getattr__
_STOCK_WAVE_INPUT_HASH = Wave._input_hash
# GH #1742: the reviewed stock Malawi Makefile has no Country cluster target.
# Use the existing operational digest scheme, never execute Make to serve
# a cached typed-empty emission. See ledger 1742-stock-cluster-empty §4.
# Renewed for GH #1275 (R22/R25 added 2024-25 to the livestock and
# people_last7days lists) after rechecking that the Makefile still has no
# Country cluster_features rule or script (the `make -n` probe of
# _has_country_builder).  Renewed again for GH #2369 (food_acquired lists the
# IHS3 factor file), GH #2398 (the kg_factor_items.csv files) and GH #2395
# (plot_inputs lists the four 2024-25 Module E and F sidecars) after the same
# recheck. Any executable Makefile edit must renew it, after
# the same recheck (a comment-only edit leaves the digest unchanged);
# tests/test_gh1742_malawi_cluster_empty_digest.py fails until then.
_MALAWI_CLUSTER_EMPTY_MAKE_DIGEST = 'd1c6a5783f7fba932f0bf635ebc1653852248155f934529f844bd26756d3dd74'


def _stock_explicit_yaml_wrapper(method_name, wave, getter=None):
    original = _STOCK_EXPLICIT_YAML_WRAPPERS.get(method_name)
    if original is None or type(wave) is not Wave:
        return False
    if getter is None:
        getter = getattr(wave, method_name, None)
    grabber = wave.grab_data
    return (getattr(getter, '__func__', None) is original
            and getattr(getter, '__self__', None) is wave
            and getattr(grabber, '__func__', None) is _STOCK_EXPLICIT_YAML_GRABBER
            and getattr(grabber, '__self__', None) is wave)


def _stock_no_cache_yaml_getter(method_name, wave, getter):
    wave_type = type(wave)
    if wave_type is not Wave:
        from ._logical_waves import LogicalTableWave
        # Tanzania's geovariable routing uses this class even for shocks.
        # Only an unremapped physical visit uses the same stock Wave key.
        if (wave_type is not LogicalTableWave or wave.wave_folder != wave.year
                or method_name in wave.country.resources.get('Logical Table Waves', {})):
            return False
    if wave_type.__getattribute__ is not object.__getattribute__:
        return False
    if method_name in _STOCK_EXPLICIT_YAML_TABLES:
        return _stock_explicit_yaml_wrapper(method_name, wave, getter)
    if (wave_type.__getattr__ is not _STOCK_DYNAMIC_YAML_GETATTR or method_name in vars(wave)
            or any(method_name in vars(cls) for cls in wave_type.__mro__)):
        return False
    grabber = wave.grab_data
    return (getattr(grabber, '__func__', None) is _STOCK_EXPLICIT_YAML_GRABBER
            and getattr(grabber, '__self__', None) is wave
            and getattr(getter, '_ordered_column_supplier', None)
                is _wave_column_schema.DirectYAMLSchemaOrigin)


_MODERN_TANZANIA_SHOCK_FILES = {'2019-20': 'HH_SEC_R.dta', '2020-21': 'hh_sec_r.dta'}


def _tanzania_local_shock_operand(wave, getter):
    leaf = _MODERN_TANZANIA_SHOCK_FILES.get(wave.year)
    if (leaf is None or wave.country.name != 'Tanzania' or wave.wave_folder != wave.year
            or not _stock_no_cache_yaml_getter('shocks', wave, getter)):
        return None
    block = wave.resources.get('shocks')
    if (not isinstance(block, dict) or block.get('file') != leaf or 'dfs' in block
            or set(_collect_file_paths_from_block(block)) != {leaf}):
        return None
    # An active projection may mirror the shipped package. Do not speculatively
    # execute a user's alternate YAML, formatting hook or helper.
    conf = Path(str(files('lsms_library') / 'countries' / 'Tanzania'))
    active = wave.country.file_path
    slots = ('_/tanzania.py', '_/mapping.py', '_/tanzania_shocks.py',
             f'{wave.year}/_/data_info.yml', f'{wave.year}/_/mapping.py',
             f'{wave.year}/_/{wave.year}.py')
    for slot in slots:
        current, stock = active / slot, conf / slot
        current_hash, stock_hash = cached_file_hash(current), cached_file_hash(stock)
        if (current_hash != stock_hash or current.is_symlink()
                or (current_hash is None and (os.path.lexists(current) or os.path.lexists(stock)))):
            return None
    return wave.file_path / 'Data' / leaf


def _recover_local_tanzania_shocks(wave, getter):
    from .local_tools import LocalSourceUnavailable, local_source_only

    source = _tanzania_local_shock_operand(wave, getter)
    if source is None:
        return None
    try:
        generation = _STOCK_WAVE_INPUT_HASH(wave, 'shocks')
    except OSError:
        return None
    if generation is None:
        return None
    token = _wave_column_schema.LOCAL_SHOCK_WAVE.set((wave, 'shocks', generation))
    try:
        with local_source_only(source) as admitted:
            fresh, origin = getter(_with_origin=True)
        if (admitted.decoded and isinstance(origin, (_wave_column_schema.DirectYAMLSchemaOrigin,
                                                    _wave_column_schema.DirectYAMLEmptySchemaOrigin))
                and _tanzania_local_shock_operand(wave, getter) == source):
            try:
                if _STOCK_WAVE_INPUT_HASH(wave, 'shocks') == generation:
                    return fresh, origin
            except OSError:
                pass  # the additional proof is optional, not a cache refusal
    except LocalSourceUnavailable:
        pass  # preserve the previous row-only hit; never fetch to repair proof
    finally:
        _wave_column_schema.LOCAL_SHOCK_WAVE.reset(token)
    return None


def _attach_table_derivations(df, country, method_name):
    """``_finalize_result``'s derivations step: the attach, then GH #2147's unlisting.

    The attach lists the purchase-gap framework entry at ``rows: 0`` on every
    ``food_expenditures`` frame, and the entry is stated only where the rung
    ran (``_settle_purchase_gap_derivation``).  Unlisting it here, the one
    place every route meets -- the derived path, the legacy and proven-empty
    routes, ``assume_cache_fresh`` -- gives a call that did not run the rung
    the attrs it had before the entry existed (PR #2154 review, finding 3).
    """
    prior = df.attrs.get('derivations')
    attach_derivations(df, country, method_name)
    if method_name == 'consumption':
        # GH #2212: only harmonised=True stamps these; it re-attaches them.
        from .consumption import unlist_harmonise_entries
        unlist_harmonise_entries(df, country, prior)
    if method_name == 'food_expenditures':
        from ._food_expenditure_coverage import _unlist_purchase_gap_entry
        _unlist_purchase_gap_entry(df, country, prior)
    elif method_name in ('crop_production', 'plot_inputs'):
        # GH #1964: the relabel-sum entries are stated only
        # by a labels= call that stamped a row (_relabel_sum._restate_derivations).
        from ._relabel_sum import unlist_relabel_sum_entry
        unlist_relabel_sum_entry(df, country, method_name, prior)
    elif method_name == 'crop_disposition':
        # GH #2015 stage 2: the valuation entries are stated only by a call
        # that ran them (crop_valuation.settle_derivations).
        from .crop_valuation import unlist_derivations
        unlist_derivations(df, country, prior)


class DerivationPointerWarning(UserWarning):
    """A table's derivations pointer could not read one of its ``Cache Dependencies`` (GH #2182).

    The table's rows are unaffected.  The dependency's registered keys are
    still listed in ``attrs['derivations']``, each with ``rows: None`` (the
    count was not read) and ``'in'`` naming the dependency.  ``rows: 0``
    means the dependency was read and carries no row with that key.  A
    dependency that registers no key has nothing to list, so for it the
    warning is the only sign; the keys of a failed dependency's own
    dependencies are not listed either.
    """


#: GH #2182: dependency reads that failed in this process.  Keyed by the
#: request (all of :func:`_dependency_read_key` but its last element); each
#: value is the state of the dependency's country parquet as the failed read
#: left it, and the failure's class and text.  A repeat call with the same
#: request and the same parquet state does not try again: it warns, saying
#: the failure is remembered, and lists the keys unread.  A different wave
#: request, data root, config root, ``assume_cache_fresh`` or ``LSMS_*``
#: setting is a different request and tries.  A parquet state that differs
#: (written, rewritten or removed since) drops the entry and tries, so a
#: failure remembered while the parquet was absent does not come back when it
#: is absent again (review e0bf26cc of ``f639e989c``, R-1).  Process
#: state, never a build input (the only reader is the pointer, which is in
#: ``_EXCLUDED_CALLABLES``).
_FAILED_DEPENDENCY_READS: dict[tuple, tuple] = {}


def _dependency_read_key(country, dep, waves):
    """What could change the outcome of the pointer's read of *dep*.

    All but the last element name the request.  The last is the state of
    *dep*'s country parquet, ``data_root()/<country>/var/<dep>.parquet``:
    ``(st_mtime_ns, st_size, st_ino)``, or ``None`` while it cannot be
    stat'ed (absent).  The memo stores it beside a failure, and a different
    state retries the read (review of PR #2318, F-A).  The mtime alone
    misses a rewrite inside one step of the filesystem's clock (about 1 ms on
    ``/local``, a whole second on Lustre) and an ``os.replace`` that keeps
    the mtime; size and inode catch those that change either.  A rewrite in
    place that keeps all three is not seen.
    """
    try:
        st = (data_root() / country.name / 'var' / f'{dep}.parquet').stat()
        built = (st.st_mtime_ns, st.st_size, st.st_ino)
    except OSError:
        built = None
    return (country.name, dep, None if waves is None else tuple(waves),
            str(data_root()), str(countries_root()),
            bool(getattr(country, 'assume_cache_fresh', False)),
            tuple(sorted((k, v) for k, v in os.environ.items() if k.startswith('LSMS_'))),
            built)


def _point_at_upstream_derivations(country, df, method_name):
    """``_finalize_result``'s second derivations step: point at the inputs (GH #2182).

    A cached table built from other cached tables (``Cache Dependencies`` in
    the country's ``data_scheme.yml``, Uganda ``income: [earnings,
    enterprise_income]``) does not derive its inputs' rows, so it does not
    relabel them.  Under the 2026-09-11 "One level up" decision
    (``SkunkWorks/derived_values.org``) it points at the table that derived
    them.  Each dependency is read through the API for the waves this frame
    serves (the frame's ``t`` values, which must be ``Country.waves`` labels).
    Every key in that frame's own ``attrs['derivations']`` summary is added
    here, with its row count and ``'in'`` naming the dependency, which is the
    shape the food tables inherit from ``food_acquired``.  A frame that serves
    no wave gets each dependency's registered entries at ``rows: 0``, without
    a read.

    **A failed read is not absence.**  A dependency that cannot be read still
    has its registered entries listed, at ``rows: None`` ("count unread", as
    opposed to ``rows: 0``, "read, and none"), and a
    :class:`DerivationPointerWarning` names the exception's class.  The
    failure is remembered in this process (``_FAILED_DEPENDENCY_READS``), so
    a repeat call does not pay for it again: it warns that the failure is
    remembered and lists the keys unread again.  A different wave request,
    data root, config root, ``assume_cache_fresh`` or ``LSMS_*`` setting
    tries again, and so does the next call that finds the dependency's
    country parquet in a different state from the one stored with the
    failure (written, rewritten or removed since); that call drops the entry.
    The state is stored as the failed read left it, so a read that removed or
    wrote that parquet before failing is still remembered on the repeat.  A
    later read that succeeds without writing the parquet (a warm one) does
    not retry, and neither does a write and a removal that both fall between
    two calls, since the state is then the one stored.

    This runs after the table's own summary and never writes over it.
    ``derivations.attach`` replaces a country's whole summary, but this step
    merges key by key, and the table's own entry wins a key both sides list
    (an entry with an empty table slot applies to every table).  Between two
    dependencies listing one key, the first dependency's entry is kept, except
    that an unread entry gives way to a count.  It is metadata only and never
    fatal: a strict lever's error in the nested read does not fail this table
    (the warning itself raises only under ``-W error``).  It is reached only
    from ``_finalize_result`` and is in ``_build_registry._EXCLUDED_CALLABLES``,
    so it moves no cache hash.
    """
    try:
        graph = getattr(country, '_country_cache_dependencies', None)
    except Exception:                           # an invalid block raises at the hash
        return
    deps = graph.get(method_name, ()) if isinstance(graph, dict) else ()
    if not deps or not isinstance(df, pd.DataFrame):
        return
    if 't' in (df.index.names or []):
        served = df.index.get_level_values('t')
    elif 't' in df.columns:
        served = df['t']
    else:
        served = None
    waves = (None if served is None
             else sorted({str(w) for w in pd.unique(served) if pd.notna(w)}))
    from .derivations import summary_for_frame
    pointer = {}
    for dep in deps:
        failure = remembered = key = None
        try:
            if waves == []:
                summary = summary_for_frame(pd.DataFrame(), country.name, dep)
            else:
                key = _dependency_read_key(country, dep, waves)
                held = _FAILED_DEPENDENCY_READS.get(key[:-1])
                if held is not None:
                    if held[0] == key[-1]:
                        remembered = held[1]
                    else:               # the parquet changed since: try again
                        _FAILED_DEPENDENCY_READS.pop(key[:-1], None)
                if remembered is None:
                    upstream = getattr(country, dep)(**({} if waves is None else {'waves': waves}))
                    record = upstream.attrs.get('derivations')
                    summary = record.get(country.name) if isinstance(record, dict) else None
        except Exception as exc:
            failure = f"{type(exc).__name__}: {exc}"
            if key is not None:
                try:        # as the failed read left the dependency's parquet
                    key = _dependency_read_key(country, dep, waves)
                except Exception:
                    pass
                _FAILED_DEPENDENCY_READS[key[:-1]] = (key[-1], failure)
        if failure is not None or remembered is not None:
            try:
                registered = summary_for_frame(pd.DataFrame(), country.name, dep)
            except Exception:
                registered = {}
            summary = {k: {**entry, 'rows': None} for k, entry in registered.items()}
            how = (f"({failure})" if failure is not None else
                   f"({remembered}; remembered from an earlier call in this process and "
                   f"not retried until the country parquet of {dep!r} is written or removed, "
                   f"or the wave request, data root, config root, assume_cache_fresh or an "
                   f"LSMS_* setting changes)")
            warnings.warn(DerivationPointerWarning(
                f"{country.name}/{method_name}: could not read {dep!r} to point at "
                f"its derivations {how}; attrs['derivations'] lists its "
                f"{len(summary)} registered key(s) with rows None (count unread).  "
                f"The data are unaffected."), stacklevel=2)
        for k, entry in (summary or {}).items():
            held = pointer.get(k)
            if held is None or (held.get('rows') is None and entry.get('rows') is not None):
                pointer[k] = dict(entry)
    if not pointer:
        return
    record = df.attrs.get('derivations')
    merged = dict(record) if isinstance(record, dict) else {}
    own = dict(merged.get(country.name) or {})
    for k, entry in pointer.items():
        own.setdefault(k, entry)
    merged[country.name] = own
    df.attrs['derivations'] = merged

class Country:
    """Primary interface to a single country's LSMS survey data.

    Provides access to all survey waves, standardized tables, and panel data.
    Tables listed in ``data_scheme`` are available as callable attributes
    (e.g. ``country.food_expenditures()``).

    Parameters
    ----------
    country_name : str
        A REGISTERED country: a directory name under ``countries_root()``
        (by default ``lsms_library/countries/``) that carries a
        ``_/data_scheme.yml`` -- e.g. ``'Uganda'``, ``'Tanzania'``.  The
        accepted names are exactly :func:`lsms_library.countries` (GH #915).
        A name with no directory raises ``ValueError`` naming the near
        misses; a directory without ``_/data_scheme.yml`` (staged microdata
        not yet wired up, e.g. ``'Bulgaria'``) raises
        :class:`~lsms_library.errors.UnregisteredCountryError`, a
        ``ValueError`` subclass, unless *allow_unregistered* is set.
    preload_panel_ids : bool
        If True, compute panel ID mappings eagerly at construction time.
        Default is False (lazy).
    verbose : bool
        Enable verbose logging.
    assume_cache_fresh : bool
        If True, read existing cached Parquet files directly, bypassing DVC
        and the normal build pipeline.  Use this when you know the cache is
        up-to-date and want to skip all existence / staleness checks.
        ``_finalize_result`` (kinship expansion, canonical spelling, dtype
        coercion, ``_join_v_from_sample``) still runs on every read — only
        the cache-lookup / DVC layer is bypassed.  Useful on clusters where
        the parquet cache has been pre-built.  Ignores ``LSMS_NO_CACHE``.

        .. note::
           This is the one escape that *also* skips the v0.8.0 content-hash
           staleness check — it is the explicit "I promise the cache
           matches current sources" mode.  With the hash check now the
           default, ``assume_cache_fresh`` is strictly weaker than the
           default path and is a candidate for deprecation (see
           SkunkWorks/dvc_object_management.org "Rethink trust_cache").
    trust_cache : bool
        Deprecated alias for ``assume_cache_fresh``.  Will be removed in
        v0.8.0.
    allow_unregistered : bool
        Opt-in for **acquisition and scaffold code** that works on a country
        directory *being built*, before (or without) a ``_/data_scheme.yml``:
        wave discovery (``data_access.discover_waves``), provenance stamping
        (``scripts/backfill_wave_provenance.py``), cache maintenance
        (``lsms-library cache clear``).  Relaxes only the
        ``_/data_scheme.yml`` requirement: the name must still be a
        non-hidden directory directly under ``countries_root()``.  Such a
        ``Country`` declares no tables; ``waves`` falls back to the
        ``Documentation/SOURCE.org`` scan.  Default ``False``; analysis code
        should never need it.

    Examples
    --------
    >>> import lsms_library as ll
    >>> uga = ll.Country('Uganda')
    >>> uga.waves
    ['2005-06', '2009-10', ...]
    >>> uga.data_scheme
    ['food_acquired', 'household_roster', ...]
    >>> food = uga.food_expenditures()
    """

    required_list = ['food_acquired', 'household_roster', 'cluster_features',
                 'interview_date', 'household_characteristics',
                 'food_expenditures', 'food_quantities', 'food_prices',
                 'fct', 'nutrition','name','_panel_ids_cache', 'panel_ids']

    def __init__(self, country_name: str, preload_panel_ids: bool = False, verbose: bool = False, assume_cache_fresh: bool = False, trust_cache: bool = False, allow_unregistered: bool = False) -> None:
        # Validate country name: reject path traversal attempts, with the
        # containment predicate countries() lists by (catalog._resolves_within).
        # It compares resolved with resolved: countries_root() returns an
        # override as given, so a relative or symlinked LSMS_COUNTRIES_ROOT
        # used to refuse every country here while countries() listed them all
        # (GH #915).  An ENTRY symlinked out of the root is refused here and
        # omitted from countries() (GH #1085, ruling (a), 2026-12-21).
        from .catalog import _has_data_scheme, _is_country_entry, _resolves_within  # lazy: catalog imports from here
        countries_dir = countries_root()
        if not _resolves_within(countries_dir, country_name):
            raise ValueError(f"Invalid country name {country_name!r}: path traversal not allowed")
        # GH #915: accept exactly lsms_library.countries() -- the SAME
        # predicate (catalog._is_registered), read from the filesystem rather
        # than the lru_cached list.  A name that is not a directory entry
        # directly under the root ('Ghana', 'Uganda/2019-20', '.dvc') is "no
        # such country"; an entry without _/data_scheme.yml is unregistered.
        if not _is_country_entry(countries_dir, country_name):
            raise ValueError(_no_such_country_message(country_name))
        if not allow_unregistered and not _has_data_scheme(countries_dir, country_name):
            raise UnregisteredCountryError(country_name, countries_dir / country_name)
        self.name = country_name
        self._panel_ids_cache = None
        self._updated_ids_cache = None
        # Tristate guard: distinguishes "never tried" from "tried and got
        # nothing".  Without this, _compute_panel_ids would re-fire (and
        # re-emit warnings) on every property access for countries that
        # don't declare panel_ids in data_scheme.yml.
        self._panel_ids_attempted = False
        if trust_cache:
            warnings.warn(
                "trust_cache is deprecated and will be removed in a future "
                "release. Use assume_cache_fresh=True instead.",
                DeprecationWarning,
                stacklevel=2,
            )
            assume_cache_fresh = True
        self.assume_cache_fresh = assume_cache_fresh
        resources = self.resources
        if not isinstance(resources, dict):
            resources = {}
        scheme_map = resources.get("Data Scheme")
        # An opt-in comes from the scheme already loaded here. Wave lookup
        # must not add a resources lookup to module or directory resolution.
        logical_table_waves = resources.get("Logical Table Waves")
        self._has_logical_table_waves = isinstance(logical_table_waves, dict) and bool(logical_table_waves)
        has_panel_ids = isinstance(scheme_map, dict) and "panel_ids" in scheme_map
        if preload_panel_ids and has_panel_ids:
            logger.info(f"Preloading panel_ids for {self.name}...")
            #ignore all the warnings
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                _ = self._compute_panel_ids()

    @property
    def file_path(self) -> Path:
        return countries_root() / self.name

    @property
    def resources(self) -> dict[str, Any]:
        if '_resources_cache' not in self.__dict__:
            var = self.file_path / "_" / "data_scheme.yml"
            if var.exists():
                with open(var, encoding="utf-8") as f:
                    self.__dict__['_resources_cache'] = load_yaml(f)
            else:
                self.__dict__['_resources_cache'] = {}
        return self.__dict__['_resources_cache']

    def _materialization_entry(self, method_name: str) -> dict[str, Any]:
        """
        Retrieve materialization metadata for a dataset from the country-level data scheme.
        """
        resources = self.resources
        if not isinstance(resources, dict):
            return {}
        scheme_map = resources.get("Data Scheme")
        if not isinstance(scheme_map, dict):
            return {}
        entry = scheme_map.get(method_name)
        if isinstance(entry, dict):
            return entry
        return {}
    
    @property
    def formatting_functions(self) -> dict[str, Callable[..., Any]]:
        function_dic = {}
        for file in [f"{self.name.lower()}.py", 'mapping.py']:
            general_mod_path = self.file_path/ "_"/ file
            function_dic.update(get_formatting_functions(general_mod_path, f"formatting_{self.name}"))

        return function_dic

    @property
    def categorical_mapping(self) -> dict[str, pd.DataFrame]:
        '''
        Get the categorical mapping for the country.
        Searches current directory, then parent directory.
        Also merges global .org files from lsms_library/categorical_mapping/ (GH #168).
        Global tables are loaded first; per-country tables override on name
        collision -- except names in ``_ADDITIVE_CATEGORICAL_TABLES`` (e.g.
        ``u``), which are row-unioned so a country inherits global rows and
        overrides only the keys it redeclares (DESIGN_u_consolidation).
        '''
        # Retain explicitly supplied private mapping overrides. A memo this
        # property owns has both a source generation and the parsed tables.
        if '_categorical_mapping_cache' in self.__dict__:
            return self.__dict__['_categorical_mapping_cache']

        global_level = Path(str(files("lsms_library")))
        try:
            global_inputs = categorical_mapping_files(global_level)
        except OSError:
            global_inputs = []

        country_level = packaged_level = None
        country_inputs = []
        for rel in ['./', '../']:
            level = Path(self.file_path / rel / "_")
            paths = categorical_mapping_files(level)
            if paths:
                country_level, country_inputs = level, paths
                # The legacy parent fallback is user-managed, not packaged.
                if rel == './':
                    packaged_level = Path("countries") / self.name / "_"
                break

        # Capture the selected file bytes and their codec together. A path
        # reopened after the key check may already name another version;
        # parse the snapshot rather than attributing those bytes to its key.
        # See .coder/ledger/1288-categorical-same-read.md.
        global_reads = _capture_categorical_files(global_level, global_inputs, Path("."))
        country_reads = (_capture_categorical_files(country_level, country_inputs, packaged_level)
                         if country_level is not None else ())
        generation = (
            tuple(item.generation for item in global_reads),
            tuple(item.generation for item in country_reads),
        )
        memo = self.__dict__.get('_categorical_mapping_memo')
        if memo is not None and memo[0] == generation:
            return memo[1]

        global_maps: dict[str, pd.DataFrame] = {}
        try:
            global_maps = load_categorical_level(
                global_level, _snapshot=global_reads,
                on_unreadable=lambda path, exc: logger.info(
                    "Skipping global categorical mapping %s: %s", path.name, exc))
        except (FileNotFoundError, OSError) as exc:
            logger.info("Global categorical_mapping directory not accessible: %s", exc)

        country_maps = (load_categorical_level(country_level, _snapshot=country_reads)
                        if country_level is not None else {})
        merged = _merge_categorical_tables(global_maps, country_maps, country=self.name)
        self.__dict__['_categorical_mapping_memo'] = (generation, merged)
        return merged

    def _unit_kg_factors(self) -> dict[str, float]:
        """``u`` label, raw or canonical -> kilograms, from this country's tables (GH #919).

        Composes the two categorical tables that already carry global defaults
        with per-country override (``_ADDITIVE_CATEGORICAL_TABLES``):

        * ``u``     -- raw label -> ``Preferred Label`` (however the country
          keys it: ``Code`` for Malawi/Mali/Uganda, ``Original Label`` for the
          rest; ``_categorical_key_column`` resolves either);
        * ``u_kg``  -- ``Preferred Label`` -> kilograms.

        Keying the MASS on the canonical unit rather than the spelling is what
        makes one row serve every variant, and what lets a country override a
        regional unit: the global table says a ``Quintal`` is 100 kg (the metric
        centner, Ethiopia), and a Central American country redeclares it as
        45.36 kg (100 lb) in its own ``u_kg``.

        **Why the composition happens HERE and not in ``transformations``.**
        The ladder is handed different spellings on different paths.  The
        derived-food dispatch is ``_aggregate_wave_data`` -> ``transform_fn`` ->
        ``_finalize_result``, and ``_aggregate_wave_data`` has already finalized
        ``food_acquired``, so on the Country path ``conversion_to_kgs`` sees the
        SERVED ``u`` (Niger 2021-22 ``Kg``); a direct call on
        ``var/food_acquired.parquet`` sees the raw one (``100. Kg``).  Returning
        a dict keyed on both spellings means nothing downstream has to know
        about label harmonisation or about ordering.

        The canonical name is emitted as a key in its own right, so a country
        whose raw labels are already canonical (Ethiopia serves ``Quintal``)
        resolves without needing a ``u`` row for it.

        The FOOD ladder is handed this dict as ``unit_kg`` by
        ``food_prices`` / ``food_quantities``; the CROP ladder
        (``transformations.harvest_kg_factors``, GH #931) reads it off
        ``crop_production.attrs['unit_kg']``, stamped as ``{country: dict}``
        by ``_finalize_result``.  The same record on ``plot_inputs`` serves
        ``seed_kg`` / ``nitrogen_kg``; crop sale valuation reads it too
        (GH #1093).
        """
        maps = self.categorical_mapping
        table = maps.get('u_kg')
        if table is None or not hasattr(table, 'columns'):
            return {}
        if 'Unit' not in table.columns or 'Kg' not in table.columns:
            warnings.warn(
                f"{self.name}: a `u_kg` categorical table must have `Unit` and "
                f"`Kg` columns; got {list(table.columns)}.  Ignoring it."
            )
            return {}

        canonical: dict[str, float] = {}
        for unit, kg in zip(table['Unit'], table['Kg']):
            try:
                value = float(kg)
            except (TypeError, ValueError):
                continue
            if not np.isfinite(value) or value <= 0:
                continue
            canonical[str(unit).strip().lower()] = value
        if not canonical:
            return {}

        factors = dict(canonical)
        u_table = maps.get('u')
        if u_table is not None and hasattr(u_table, 'columns') \
                and 'Preferred Label' in u_table.columns:
            source = _categorical_key_column(u_table)
            if source is not None:
                for raw, preferred in zip(u_table[source], u_table['Preferred Label']):
                    key = str(preferred).strip().lower()
                    if key in canonical:
                        factors[str(raw).strip().lower()] = canonical[key]
        return factors

    def _no_kg_factor_cells(self) -> tuple[tuple[str, str | None], ...]:
        """Declared ``(item, unit)`` cells that get NO inferred kg (GH #1042).

        Read from ``countries/{C}/_/no_kg_factor.yml`` at READ time and passed
        to :func:`transformations.food_kg_factors` as ``no_kg=``.  A country
        script that builds from the Country food API (Uganda ``nutrition``)
        bakes it into a parquet, so since GH #2089 the file is hashed into
        every L2-country hash of a country that has it
        (:func:`_no_kg_factor_hash_parts`); ``Wave._input_hash`` does not read
        it.

        Each entry needs ``item`` and a non-empty ``reason``; ``units`` is an
        optional list (absent = every unit of the item).  An entry without a
        reason is refused: a declaration that removes kilograms from served
        rows must say why.  So is a ``units`` that is present but not a
        non-empty list of non-empty strings (GH #1042 red team r3, R4): a
        scalar ``units: Single`` used to be iterated character by character
        and declare nothing, and ``units: []`` (or a bare ``units:``) declares
        nothing where an absent key declares every unit.  A label that does
        not occur in the frame is reported at use, by
        :class:`~lsms_library.transformations.UnmatchedNoKgCellWarning`.
        """
        path = Path(countries_root()) / self.name / "_" / "no_kg_factor.yml"
        if not path.exists():
            return ()
        with open(path, encoding="utf-8") as fh:
            doc = yaml.safe_load(fh) or {}
        entries = doc.get('no_kg_factor') or []
        cells: list[tuple[str, str | None]] = []
        for e in entries:
            if not isinstance(e, dict) or not e.get('item') \
                    or not str(e.get('reason') or '').strip():
                raise ValueError(
                    f"{path}: every no_kg_factor entry needs an `item` and a "
                    f"`reason`; got {e!r}")
            if 'units' not in e:
                cells.append((str(e['item']), None))
                continue
            units = e['units']
            if not (isinstance(units, list) and units
                    and all(isinstance(u, str) and u.strip() for u in units)):
                raise ValueError(
                    f"{path}: no_kg_factor entry {e['item']!r}: `units` must be "
                    f"absent (every unit of the item) or a non-empty list of "
                    f"non-empty unit labels (quote a numeric label); got "
                    f"{units!r}")
            cells.extend((str(e['item']), u) for u in units)
        return tuple(cells)

    @property
    def mapping(self) -> dict[str, Any]:
        return {**self.categorical_mapping, **self.formatting_functions}

    def _resolve_materialize_stages(self, method_name: str, waves: list[str]) -> list[StageInfo]:
        """
        Resolve materialize stage information for the given method and waves.
        Returns an empty list if no matching stages are registered.
        """
        try:
            stage_map = _load_materialize_stage_map(str(self.file_path.parent))
        except FileNotFoundError:
            return []

        resolved: list[StageInfo] = []

        for wave in waves:
            key = (self.name, wave, method_name)
            info = stage_map.get(key)
            if not info:
                key = (self.name, None, method_name)
                info = stage_map.get(key)
            if not info:
                return []
            resolved.append(info)

        if not resolved:
            info = stage_map.get((self.name, None, method_name))
            if info:
                resolved.append(info)

        return resolved

    @cached_property
    def wave_folder_map(self) -> dict[str, str]:
        """Logical wave labels mapped to physical folders, resolved on first read.

        Reuse ``waves``' metadata precedence. Keep its mapping object so public
        assignment, mutation and later ``waves`` refreshes behave as before.
        Countries without a declared map use the logical labels as folders.
        """
        _ = self.waves
        return self.__dict__.get('wave_folder_map', {})

    @property
    def waves(self) -> list[str]:
        """List of names of waves available for country.
        """
        # Let's first check if there is a 'waves' or 'Waves' defined in {self.name}.py in the _ folder.
        # If 'waves' exists, we will use it. If 'Waves' (usually a dictionary) exists, we will use its keys.
        general_module_filename = f"{self.name.lower()}.py"
        general_mod_path = self.file_path / "_" / general_module_filename

        if general_mod_path.exists():
            spec = importlib.util.spec_from_file_location(f"{self.name.lower()}", general_mod_path)
            module = importlib.util.module_from_spec(spec)
            _exec_declared_source_module(spec, module)
            if hasattr(module, 'wave_folder_map'):
                self.wave_folder_map = module.wave_folder_map
            if hasattr(module, 'waves'):
                return sorted(module.waves)
            elif hasattr(module, 'Waves'):
                return sorted(list(module.Waves.keys()))
        # Or if waves is defined in the data_scheme.yml file
        elif self.resources.get('Waves'):
            self.wave_folder_map = self.resources.get('wave_folder_map') or {}
            return sorted(self.resources.get('Waves'))
        #Otherwise, we will check the directory for subdirectories that contain 'Documentation' and 'SOURCE'.
        waves = [
            f.name for f in self.file_path.iterdir()
            if f.is_dir() and ((self.file_path / f.name / 'Documentation' / 'SOURCE.org').exists() or (self.file_path / f.name / 'Documentation' / 'SOURCE').exists())
        ]
        return sorted(waves)

    @property
    def notes_path(self) -> Path:
        """Path to this country's ``_/CONTENTS.org``."""
        return self.file_path / "_" / "CONTENTS.org"

    def notes(self, topic: str | None = None,
              state: str | None = None) -> str:
        """This country's ``CONTENTS.org`` -- its recorded idiosyncrasies.

        ``CONTENTS.org`` is where the repository records what is odd about a
        survey: identifier conventions, design quirks, known defects, and
        decisions already taken with their reasons.  It was previously
        reachable only by navigating the filesystem, which meant anyone
        working through the API could not find it.

        Parameters
        ----------
        topic : str, optional
            Case-insensitive substring matched against headline **text**
            (body text is not searched).  Returns each matching headline with
            its whole subtree, since the useful detail is nested -- a
            country's ``Weights`` and ``Strata`` live under its ``Sampling
            Design``.  When a parent and a descendant both match, only the
            parent is returned; it already contains the descendant.
        state : str, optional
            TODO keyword to filter on, e.g. ``'WAITING'``.  A closed GitHub
            issue can still leave a live caveat parked here, so
            ``notes(state='WAITING')`` is the quick answer to "what is still
            open for this country?".

        Returns
        -------
        str
            The matching text, or ``''`` when nothing matches.  A country
            with no ``CONTENTS.org`` warns and returns ``''``, following
            :meth:`Wave.license`.

        See Also
        --------
        note_topics : the headlines available to pass as ``topic``.
        """
        from . import notes as _notes

        path = self.notes_path
        if not path.exists():
            warnings.warn(f"No CONTENTS.org for {self.name} ({path})")
            return ""
        return _notes.extract(path.read_text(encoding="utf-8"), topic=topic, state=state)

    @property
    def note_topics(self) -> list[tuple[int, str | None, str]]:
        """``(level, TODO keyword, headline)`` for every heading in the notes.

        The discovery half of :meth:`notes`, and the load-bearing half: the
        headline vocabulary is largely ad hoc -- counts range from 11 headings
        to 124 -- so nobody guesses ``'Household Presence / MonthsSpent'``.
        This is to :meth:`notes` what :attr:`data_scheme` is to the table
        methods.
        """
        from . import notes as _notes

        path = self.notes_path
        if not path.exists():
            warnings.warn(f"No CONTENTS.org for {self.name} ({path})")
            return []
        return [(h.level, h.keyword, h.text)
                for h in _notes.parse(path.read_text(encoding="utf-8"))]

    @property
    def population(self) -> dict[str, "PopulationRecord"]:
        """``{wave: PopulationRecord}`` -- what each wave's sample REPRESENTS.

        The universe is a property of the ``(country, wave)`` cell, not of the
        country: Ethiopia ESS W1 covered rural areas and small towns while W4
        is national, so a panel across them pools two populations.  Read from
        ``{country}/_/population.yml``; see :mod:`lsms_library.population`.

        Every record carries ``universe_tag`` (an EDITORIAL reading, never a
        quote) together with ``source_type`` and ``confidence``, which say where
        the statement came from and how strongly it is a universe statement at
        all.  Quoting the tag without those two turns a judgement into a fact.

        Empty for a country the 2026-07-21 sweep did not reach.
        """
        return population_records(self.name)

    @property
    def sampling(self) -> dict[str, "SamplingRecord"]:
        """``{wave: SamplingRecord}`` -- how each wave's sample was DRAWN.

        The sibling of :attr:`population` (what the sample REPRESENTS): stages,
        PSU, stratification, selection, oversamples and panel role, per wave,
        read from ``{country}/_/sampling.yml``; see
        :mod:`lsms_library.sampling` (GH #793).

        A record's optional ``geography`` describes area labels by table
        and column. For example, on Albania's 2003 record,
        ``rec.geography["cluster_features"]["Region"]`` describes a survey
        stratum code. The same record travels in frame attributes.

        ``design_tag`` is an EDITORIAL reading and travels with ``source_type``
        and ``confidence``; ``rec.documented`` is ``False`` for a record that
        was inferred from data rather than read in a document.

        Empty for a country nobody has curated -- an absence of information,
        not a finding.
        """
        return sampling_records(self.name)

    def derivations(self, table: str | None = None) -> dict:
        """``{key: DerivationRecord}`` -- served numbers that are NOT survey answers.

        Every entry names a construction the library performs on this
        country's data (a wave script, or a framework-level rule with an
        empty country slot): the ``rule``, the ``function`` that implements
        it, the ``inputs`` callable that returns the raw answers by their
        original names, and the ``assumptions`` with their ``basis``.  Rows
        carrying a derivation are labelled in the served table's
        ``Derivation`` column with the same key.  Read from
        ``{country}/_/derivations.yml`` and ``lsms_library/derivations.yml``;
        see :mod:`lsms_library.derivations` and
        ``SkunkWorks/derived_values.org``.

        Parameters
        ----------
        table : str, optional
            Restrict to entries for this table (an entry with an empty table
            slot applies to every table).
        """
        return _derivation_records_for(self.name, table)

    def derivation_inputs(self, key: str, wave: str | None = None) -> pd.DataFrame:
        """The exact raw survey answers a derivation was computed from.

        Resolves the entry's ``inputs`` callable and returns its frame: the
        ORIGINAL variable names, at the input grain, re-read from the source
        through ``get_dataframe``.  Slow and exact; nothing is cached.  A user
        who wants the value under a different assumption re-derives it from
        this -- the derivation function itself takes no options.

        The household level ``i`` is re-keyed through ``updated_ids`` exactly
        as ``_finalize_result`` re-keys every served table, so the frame joins
        to the served rows by ``(t, i, ...)``.  Without this the raw frame
        carries the survey's own household id -- GhanaLSS 1988-89 serves
        ``'101332'`` / ``'101332_1'`` (a panel re-key plus a split-household
        suffix, GH #548) where ``Y12B.DAT`` says ``'200103'`` -- and "the exact
        inputs of this row" would not be findable from the row.
        """
        records = self.derivations()
        if key not in records:
            raise KeyError(
                f"{self.name} has no derivation {key!r}; registered: "
                f"{sorted(records)}")
        self._refresh_panel_sources()
        frame = _call_derivation_inputs(records[key], wave=wave, country=self.name)
        if (
            isinstance(frame.index, pd.MultiIndex)
            and {'t', 'i'} <= set(frame.index.names)   # id_walk needs both
            and not frame.attrs.get('id_converted')
            and self.updated_ids is not None
        ):
            # Raw survey rows by construction: tell id_walk so, or a small
            # frame of only chained ids would be refused as undecidable
            # (GH #1245 review: Malawi inputs carry 1-2 households per wave).
            frame = id_walk(frame, self.updated_ids, state='raw')
        return frame

    def provenance(self) -> pd.DataFrame:
        """Tabular survey of source + license per wave.

        Reads ``<wave>/Documentation/SOURCE.org`` and
        ``<wave>/Documentation/LICENSE.org`` for every wave in
        :attr:`waves`.  Useful for AER-style data-editor reviews where
        the reviewer wants programmatic provenance verification
        rather than poking at the filesystem.

        Returns
        -------
        pandas.DataFrame
            Indexed by wave label ``t``.  Columns:

            - ``source`` — verbatim contents of ``SOURCE.org``,
              or ``pd.NA`` if the file is missing.  Typically a
              World Bank Microdata catalog URL.
            - ``license`` — verbatim contents of ``LICENSE.org``,
              or ``pd.NA``.  May be a URL, full terms text, or both,
              depending on what's recorded for that wave.
            - ``documentation_path`` — filesystem path to the wave's
              ``Documentation/`` directory.

        Reads silently --- no warnings for waves missing one or both
        files.  Use :attr:`Wave.license` / :attr:`Wave.data_source`
        directly if you want the warning side effect on miss.
        """
        rows = []
        for t in self.waves:
            wave = self[t]
            doc = wave.documentation_path
            src_path = doc / "SOURCE.org"
            lic_path = doc / "LICENSE.org"
            rows.append({
                't': t,
                'source': src_path.read_text(encoding="utf-8") if src_path.exists() else pd.NA,
                'license': lic_path.read_text(encoding="utf-8") if lic_path.exists() else pd.NA,
                'documentation_path': str(doc),
            })
        if not rows:
            return pd.DataFrame(
                columns=['source', 'license', 'documentation_path']
            ).rename_axis('t')
        return pd.DataFrame(rows).set_index('t')

    @property
    def features(self) -> list[str]:
        """The tables this country provides -- a synonym for :attr:`data_scheme`.

        The library talks about *features* nearly everywhere: :class:`Feature`
        assembles one across countries, the coverage matrix grades
        ``(country, feature, wave)`` cells, and the guides are written in those
        terms.  The attribute that lists them was named instead after the
        ``data_scheme.yml`` file it happens to read.  Both names now work, so
        the vocabulary a reader arrives with is the one that answers.

        Deliberately a synonym and not a rename with a deprecation:
        ``data_scheme`` is used throughout the countries' own scripts and in
        published notebooks, and the file it is named for is not going away.
        """
        return self.data_scheme

    @property
    def data_scheme(self) -> list[str]:
        """List of data objects available for country.

        Includes derived tables when their sources are present. For
        ``crop_expenditures`` the country must supply calculation rules.
        """
        data_info = self.resources
        data_list = list(data_info.get('Data Scheme', {}).keys()) if data_info else []
        # Surface derived tables when their source is present
        _derived_sources = {
            **{k: 'food_acquired' for k in self._FOOD_DERIVED},
            **{k: 'household_roster' for k in self._ROSTER_DERIVED},
        }
        for derived, source in _derived_sources.items():
            if source in data_list and derived not in data_list:
                data_list.append(derived)
        if _crop_expenditures.TABLE not in data_list:
            data_list.extend(_crop_expenditures.listed(self.name))
        return data_list
        # # return list of python files in the _ folder
        # py_ls = [f.stem for f in (self.file_path / "_").iterdir() if f.suffix == '.py']

        # # Customed
        # replace_dic = {'unitvalues': ['food_prices'],
        #                 'other_features': ['cluster_features']}
        # # replace the key with the value in the dictionary
        # for key, value in replace_dic.items():
        #     if key in py_ls:
        #         py_ls.remove(key)
        #         py_ls.extend(value)
        # required_list = self.required_list
        
        # data_scheme = set(data_list).union(set(py_ls).intersection(required_list))
        # #data_scheme = set(data_list).union(set(py_ls).union(required_list))

        # return list(data_scheme)

    def _validate_waves(self, waves):
        """Prepare an explicit selection before any cache or derived work."""
        # Snapshot iterators once; preserve order/duplicates and the existing
        # invalid-key error without constructing valid Waves (ledger 1210, section 4).
        selected = waves if isinstance(waves, list) else list(waves)
        available = self.waves
        for year in selected:
            if year not in available:
                self[year]
        return selected

    def __getitem__(self, year: str) -> Wave:
        # Ensure the year is one of the available waves
        if year in self.waves:
            wave_folder = self.wave_folder_map.get(year, year)
            if self.__dict__.get('_has_logical_table_waves'):
                from ._logical_waves import LogicalTableWave
                return LogicalTableWave(year, wave_folder, self)
            return Wave(year, wave_folder, self)
        else:
            raise KeyError(f"{year} is not a valid wave for {self.name}")

    def _market_lookup(self, column: str = 'Region') -> pd.DataFrame | None:
        """Return a cached (t, v) -> m mapping derived from cluster_features.

        Parameters
        ----------
        column : str
            Which cluster_features column to use as the market identifier
            (e.g. ``'Region'``, ``'District'``).

        Returns
        -------
        pd.DataFrame
            With columns ``t``, ``v``, ``m``, or None when every wave lacks
            geography. A failed geography read still raises.
        """
        cache_key = f"_market_lookup_cache_{column}"
        cached = getattr(self, cache_key, None)
        if cached is not None:
            return cached

        cf_parts = []
        needs_country_loader = False
        deferred_warning = None
        wave_failure = None
        for wave in self.waves:
            try:
                w = self[wave]
                with _wave_fallback_probe(w, 'cluster_features') as probe:
                    c = w.cluster_features()
                if (c.empty and 'cluster_features' in w.data_scheme
                        and not w.resources.get('cluster_features')):
                    # A cold script wave can need the Country loader's existing
                    # script fallback when there is no Makefile (GH #1440).
                    deferred_warning = probe.deferred_warning
                    needs_country_loader = True
                    break
                if probe.deferred_warning is not None:
                    warnings.warn(probe.deferred_warning)
                if not c.empty:
                    cf_parts.append(c.reset_index())
            except _UnbuildableScriptWave:
                # GH #2079: a refused wave file (written before the upgrade)
                # the Wave route cannot rebuild; the Country loader evicts and
                # rebuilds it (#479), as for a cold wave above.
                needs_country_loader = True
                break
            except (FileNotFoundError, KeyError, ValueError) as exc:
                wave_failure = exc
                # Surface as a warning rather than an info-level log so that
                # YAML / data-shape config bugs don't silently drop entire
                # waves from market-keyed lookups.  Pre-2026-05-05 this was a
                # logger.info that never reached users without explicit log
                # configuration; the silent drop hid the Malawi 2013-14 /
                # 2016-17 df_geo schema bug for years.
                warnings.warn(
                    f"_market_lookup: skipping cluster_features for "
                    f"{self.name}/{wave} ({type(exc).__name__}: {exc}). "
                    f"Rows from this wave will be absent from any "
                    f"{column!r} lookup; check that this wave's "
                    f"cluster_features YAML matches its source files.",
                    RuntimeWarning,
                    stacklevel=2,
                )
                continue

        if needs_country_loader:
            # Reuse the declared all-wave loader once, outside the wave-skip
            # catch: its failures must reach Country/Feature callers. Its
            # result already has categorical mappings; do not apply them twice.
            cf = self.cluster_features().reset_index()
            if cf.empty and deferred_warning is not None:
                warnings.warn(deferred_warning)
        else:
            cf = pd.concat(cf_parts, ignore_index=True) if cf_parts else None

        if cf is None or cf.empty:
            if wave_failure is not None or cf_parts:
                raise RuntimeError(
                    "cluster_features returned no data for any wave."
                ) from wave_failure
            return None

        if column not in cf.columns:
            available = [c for c in cf.columns if c not in ('i', 't', 'v')]
            raise KeyError(
                f"'{column}' not in cluster_features columns. "
                f"Available: {available}"
            )

        if not needs_country_loader:
            # Match the Country fallback exactly once, without relabelling
            # identity keys or unrelated cluster attributes (GH1440).
            cf[column] = self._apply_categorical_mappings(cf[[column]])[column]

        lookup = (cf[['t', 'v', column]]
                  .dropna(subset=[column])
                  .drop_duplicates(subset=['t', 'v']))
        lookup = lookup.rename(columns={column: 'm'})
        lookup['m'] = lookup['m'].astype(str).str.strip()
        lookup = lookup[lookup['m'] != 'nan']

        setattr(self, cache_key, lookup)
        return lookup

    def _join_v_from_sample(self, df: pd.DataFrame) -> pd.DataFrame:
        """Join cluster identity ``v`` from sample() onto *df*.

        Only call when ``sample`` is in ``data_scheme`` and *df* has
        ``i`` and ``t`` in its index but not ``v``.  Let the Sample
        reader check freshness on each join.  An instance-level lookup
        could retain old clusters after a cover or its cache changed.

        **The join reads every wave's ``sample`` (GH #1897, kept by ruling
        2026-12-01).**  ``self.sample()`` is called with no ``waves=``, so a
        household-table request for a subset of waves still builds, and
        needs the sources of, every wave's ``sample``.  Where ``sample`` is a
        wave script target (Nigeria, Ethiopia, Tanzania, Albania,
        GhanaAHIES), another wave's missing cover surfaces as the Make
        child's ``subprocess.CalledProcessError``, not as
        ``FileNotFoundError``, so it raises rather than taking the
        served-without-``v`` path below.

        **A sample that refuses raises (GH #1546).**  Two things leave *df*
        without ``v``, both with a :class:`SampleUnavailableWarning` on every
        table served that way: a source of ``sample`` that is not there, and a
        ``sample`` with no ``v`` column.  Any other exception is ``sample``'s
        own, and is not caught: this used to catch ``KeyError``, ``ValueError`` and
        ``AttributeError`` and log them at INFO, which served every household
        table of a country with no ``v`` when a guard fired or a hook had a bug.
        """
        try:
            sample = self.sample()
        except FileNotFoundError as exc:
            gap = f"sample() could not read a source ({exc})"
        else:
            gap = None if 'v' in sample.columns else "sample() has no `v` column"
        if gap is not None:
            warnings.warn(
                f"{self.name}: served without `v`: {gap}.  A later "
                f"groupby on `v`, and any cluster-level table, will not see these rows "
                f"by cluster.",
                SampleUnavailableWarning, stacklevel=2)
            return df

        idx_names = list(df.index.names)
        flat = df.reset_index()
        # Coerce join keys to string for safe matching
        for key in ['i', 't']:
            if key in flat.columns:
                flat[key] = flat[key].astype(str)
        v_lookup = sample[['v']].reset_index()
        v_lookup['i'] = v_lookup['i'].astype(str)
        v_lookup['t'] = v_lookup['t'].astype(str)

        flat = flat.merge(v_lookup, on=['i', 't'], how='left')

        # Silent-skip guard (GH #256).  A wave whose roster `i` does not
        # intersect sample's `i` for the same `t` produces rows with NaN v
        # after the left-merge.  Downstream groupby() in
        # ``roster_to_characteristics`` and the food-derivation pipeline
        # drops NaN-keyed rows by default, silently swallowing the entire
        # wave.  Tajikistan/1999 pre-PR #253 was the worked example:
        # ``Country('Tajikistan').household_characteristics()`` returned
        # ``(10306, 15)`` -- 3 waves, with 1999 silently missing -- when
        # the roster declared ``i: hhid`` but sample declared
        # ``i: [pop_pt, hhid]``.  Warn here so the next such drift
        # surfaces immediately rather than via manual universe scan.
        if 't' in flat.columns and 'v' in flat.columns:
            nan_v_per_wave = flat.groupby('t')['v'].apply(
                lambda s: s.isna().mean() if len(s) else 0.0
            )
            fully_nan = sorted(
                str(t) for t, frac in nan_v_per_wave.items() if frac == 1.0
            )
            if fully_nan:
                warnings.warn(
                    f"{self.name}: waves {fully_nan} have 100% NaN v after "
                    f"_join_v_from_sample; these will be silently dropped "
                    f"from derived tables (household_characteristics, "
                    f"food_expenditures, food_prices, food_quantities) by "
                    f"the downstream groupby.  Check i-key compatibility "
                    f"between the roster source and the sample table -- "
                    f"compare wave-level data_info.yml's `idxvars.i` on "
                    f"each side.  See GH #256 for context and PRs #244 / "
                    f"#253 / #255 for the established fix pattern.",
                    UserWarning,
                    stacklevel=2,
                )

        # Normalize v to canonical pd.StringDtype.  sample() may return v as
        # int64, float64 (left-merge with NaN converts int→float), or plain
        # object; mixed dtypes across waves cause pyarrow serialisation failures
        # when the caller does df.to_parquet().  Enforce a uniform string dtype
        # here so Feature('housing')([...]) concatenation is always clean.
        # Fixes GH #142.
        # The coercion is `format_id` -- the SAME rule `df_data_grabber`
        # applies to every `idxvars` entry, and therefore to
        # `cluster_features.v`, which is the column this joined `v` has to
        # compare equal to.  `sample` declares `v` as a *column*, so
        # `format_id` never ran on it at grab time (CLAUDE.md "Gotchas with
        # Teeth": auto-applied to idxvars, NOT to myvars) and this is the only
        # place the two sides are reconciled.
        #
        # It replaces `str(int(float(x)))`, which normalised a float but also
        # rewrote a string id that was already canonical: Ethiopia's
        # zero-padded 15-digit EA id '010101088801601' came back
        # '10101088801601' and matched no cluster (GH #819; raw match against
        # cluster_features was 9-46% by wave).  `format_id` strips a trailing
        # decimal only when the whole string is numeric ('1013.0' -> '1013')
        # and preserves leading zeros -- see its docstring and GH #222.
        # Behaviour change worth naming: it does not catch OverflowError, so a
        # non-finite v now raises instead of passing through as 'inf'.
        # NaN / '' / '.' return None, which `astype(StringDtype)` renders pd.NA.
        if 'v' in flat.columns:
            flat['v'] = flat['v'].map(format_id).astype(pd.StringDtype())

        # Insert v after t in the index
        new_idx = []
        for n in idx_names:
            new_idx.append(n)
            if n == 't':
                new_idx.append('v')
        if 'v' not in new_idx:
            new_idx.append('v')
        result = flat.set_index(new_idx)
        # This merge DISAGREES on attrs (tests/test_population.py::
        # TestVJoinIsADisagreeingMerge), so it would drop them.  We
        # preserve them as a *performance* hint: the surviving
        # id_converted flag lets _finalize_result skip a redundant
        # id_walk pass.  Correctness does not depend on it -- id_walk is a
        # single-pass rename that recognises an already-walked wave from
        # its own ids and leaves it alone (GH #1245; _walk_partition in
        # local_tools.py and tests/test_id_walk.py).
        # Historical context: commit 4db41a27 added this line as a
        # correctness fix for the Burkina Faso 2021-22 chain-collision
        # bug, before id_walk itself was made safe.
        result.attrs = dict(df.attrs)
        return result

    def _valuation_geo(self, waves=None, rungs=None, table='food_expenditures'):
        """Coarser geographic rungs for ``food_expenditures(valuation=...)``.

        *table* names the call in the warnings only:
        ``crop_disposition(valuation=...)`` reads the same rungs (GH #2015).

        The finest rung, ``v``, rides on ``food_acquired``'s own index and
        needs no lookup.  This assembles whatever coarser rungs of
        :data:`~lsms_library.transformations.VALUATION_GEO_LEVELS` this
        country's ``cluster_features`` actually carries, ordered finest ->
        coarsest, indexed on ``(t, v)``.

        **Degrade loudly, and only for an absence** (GH #2157).  A country
        that declares no ``cluster_features``, or whose source file is not
        held (``FileNotFoundError``), runs on ``v`` and the national rung with
        a warning; any other exception from ``cluster_features`` propagates.
        That includes a source that cannot be fetched (Mali offline raises
        ``EndpointConnectionError``) and a failing script behind a
        script-built table: its ``make`` subprocess raises
        ``CalledProcessError``, even when the cause is a missing source
        (Tanzania offline); PR #2213 review.
        A country with no ``District`` column gets a
        shorter ladder, which is not an error -- the national fallback in
        ``median_price_valuation`` is unconditional, so the missing rungs
        cost no row its price (rows the donor and Site Q rules leave
        unvalued stay so whatever the ladder, GH #2084) -- but it means the imputed
        price comes from a coarser market
        than the caller may assume.  Ethiopia is the case in point: it degrades
        to fewer rungs than EPAR's own admin cascade.  So the rungs available
        and the rungs missing are BOTH named in a
        :class:`~lsms_library.transformations.ValuationLadderWarning`, rather
        than left to be inferred from silence.

        *rungs* is the call's ``valuation=`` (a name or a tuple), used only
        to word the warnings: ``purchase_gap_median`` has NO unconditional
        fallback (ruling R2), so a call that runs it is told that a gap no
        remaining step serves stays blank, and that when ``cluster_features``
        fails the gaps those steps would have priced go to the national step.
        A call that names only ``own_price`` / ``median_price`` (or passes no
        *rungs*) gets the wording it always got.
        """
        from .transformations import (PURCHASE_GAP_RUNGS, VALUATION_GEO_LEVELS,
                                      ValuationLadderWarning)
        named = ((rungs,) if isinstance(rungs, str) else tuple(rungs or ()))
        gap_rung = any(r in PURCHASE_GAP_RUNGS for r in named)
        coarse = [c for c in VALUATION_GEO_LEVELS if c != 'v']
        geo = None
        have, missing = [], list(coarse)
        try:
            cf = self.cluster_features(waves=waves)
        except (FileNotFoundError, AttributeError) as exc:
            # GH #2157: a failure must not read as absence.  Degrade only
            # where the country declares no cluster_features (``__getattr__``
            # raises AttributeError: GhanaSPS, Panama) or a source file is not
            # held (FileNotFoundError, as ``_join_v_from_sample`` does).  A
            # refusal -- a strict lever's error, a GrainConflict, a failed
            # build -- used to be caught here too and became a coarser price.
            if (isinstance(exc, AttributeError)
                    and 'cluster_features' in (self.data_scheme or ())):
                raise
            gap_note = (
                "  purchase_gap_median therefore prices the gaps those steps "
                "would have served at the national step, the least accurate "
                "one, where three other households bought the food; any "
                "other gap stays blank." if gap_rung else "")
            warnings.warn(
                f"{self.name}/{table}(valuation=...): "
                f"cluster_features is unavailable ({exc!r}), so the price "
                f"ladder runs on 'v' and the national rung only; "
                f"{coarse} are not available.{gap_note}",
                ValuationLadderWarning, stacklevel=2)
            return None
        if isinstance(cf, pd.DataFrame) and not cf.empty:
            have = [c for c in coarse if c in cf.columns]
            missing = [c for c in coarse if c not in cf.columns]
            if have:
                geo = cf[have]
        if missing:
            full = list(VALUATION_GEO_LEVELS) + ['national']
            if table == 'crop_disposition':
                # GH #2015 stage 2: a use is priced only by sales of its crop
                # in its own state, so "every row is still priced" is false.
                consequence = (
                    f"A use whose crop sold in its state anywhere in the wave "
                    f"is still priced (at worst by the national median, under "
                    f"its own key below 10 sales), but the price may be drawn "
                    f"from a coarser market than the full {full} ladder would "
                    f"give.")
            elif not gap_rung:
                consequence = (
                    f"The missing rungs cost no row its price (the national "
                    f"rung is an unconditional fallback), but the imputed "
                    f"price is drawn from a coarser market than the full "
                    f"{full} ladder would give.")
            else:
                consequence = (
                    f"purchase_gap_median has no unconditional fallback: a gap "
                    f"that no remaining step, national included, serves with "
                    f"three other households stays blank, and a gap it does "
                    f"serve may be priced from a coarser market than the full "
                    f"{full} ladder would give.")
                if 'median_price' in named:
                    consequence = (
                        "The missing rungs cost no median_price row its "
                        "price (its national rung is an unconditional "
                        "fallback); "
                        + consequence)
            warnings.warn(
                f"{self.name}/{table}(valuation=...): geographic "
                f"price ladder degraded.  Rungs available: "
                f"{['v'] + have + ['national']}; not available in "
                f"cluster_features: {missing}.  {consequence}",
                ValuationLadderWarning, stacklevel=2)
        return geo

    def _add_market_index(self, df: pd.DataFrame, column: str = 'Region',
                          *, table: str | None = None) -> pd.DataFrame:
        """Join a market identifier ``m`` onto *df*, preferring the HH-level
        source.

        On Tanzania household tables, ``ResidenceRegion`` and
        ``ResidenceDistrict`` select the place of residence at the interview
        (GH #2591). The latter uses "region / district" and requires both
        names. Use the sampled cluster in 2008-09 and ``household_residence``
        on ``(i, t)`` thereafter. A missing current address stays missing,
        even when the cluster is known.

        Otherwise look ``column`` up first from ``sample()`` (HH-level, keyed on
        ``(i, t)``) and fall back to ``cluster_features()`` (cluster-level,
        keyed on ``(t, v)``) for rows where sample has no value.  Prior
        implementations had the opposite priority, which systematically
        reassigned HH whose own survey-reported region differed from the
        cluster's modal label — for Uganda that affected ~145 HH per wave
        relative to the retired ``other_features()`` path.

        ``cluster_features`` is retained as a fallback so countries whose
        ``sample()`` doesn't expose ``column`` still get a market label
        (via the historical cluster-level path).

        If ``sample()`` cannot read a source and *df* has no ``v``, its
        original availability exception is raised: the cluster lookup needs
        an existing household-to-cluster relation.

        A row that gets no label from either source is **kept, with ``m``
        NA** -- the shape ``groupby(..., dropna=False)`` would give -- and
        reported by :meth:`_report_unlabelled_markets`.  It used to be deleted
        here with no signal (``dropna(subset=['m'])``): measured at
        ``3a33f2869``, Albania 2012 ``sample(market='Region')`` lost 6,671
        of 6,671 households and Tanzania ``market='District'`` every
        household of 2008-09 and 2010-11.

        A **household** frame (one with an ``i`` level) comes back with ``m``
        inserted after ``t`` and ``v`` removed: ``i`` still identifies the
        unit.  A **cluster-grain** frame (``v`` and no ``i``:
        ``cluster_features``, ``community_prices``, Tanzania
        ``community_cluster_xwalk``) keeps ``v``, because ``v`` IS its unit,
        and gains ``m`` immediately after it -- ``(t, v, m, ...)``.  Its label
        comes from ``cluster_features`` on ``(t, v)`` alone; ``sample()`` is
        not consulted (GH #1909: dropping ``v`` there served a non-unique
        ``(t, m)`` index, or raised ``KeyError: 'i'`` when ``sample()``
        carried the column).  The cluster label is matched on the exact
        ``(t, v)`` first and, for rows that leaves unlabelled, on a
        spelling-insensitive id (leading zeros, a trailing ``.0``); a key that
        ``cluster_features`` labels two ways raises ``MergeError`` only when
        a row of *df* carries it.  A frame with neither an ``i`` nor a ``v``
        index level raises ``ValueError``.

        A name in ``_RENAMED_MARKETS`` (Azerbaijan's ``'Rayon'``, GH #2842)
        is read as the column's present name, with a ``DeprecationWarning``.
        """
        asked = column  # what the caller typed; messages say market=<this>
        column = _current_market_name(self, column)
        idx_names = list(df.index.names)
        flat = df.reset_index()

        def mark_country_market(result):
            if not result.empty:
                result.attrs["market_fallback"] = {
                    "market": self.name, "column": column,
                }
                if not _MARKET_FALLBACK_DEFERRED.get():
                    warnings.warn(
                        f"{self.name}: market={asked!r} has no geography; "
                        "the whole survey is one market. See df.attrs['market_fallback'].",
                        MarketFallbackWarning, stacklevel=3,
                    )
            return result

        def _normalize_v(series):
            """Normalize cluster IDs to strings, stripping .0 from floats."""
            def _norm(x):
                if pd.isna(x) or x == '':
                    return pd.NA
                try:
                    return str(int(float(x)))
                except (ValueError, OverflowError):
                    return str(x).strip()
            return series.map(_norm)

        if 'v' in idx_names and 'i' not in idx_names:
            # --- CLUSTER grain (GH #1909): v is the unit, so it stays ---
            # Keys live in temporary columns: the household fallback below
            # rewrites flat['t'] / flat['v'] in place, which is harmless only
            # because it then drops v.  Here v is served, so '007' must stay
            # '007'.
            def _raw_v(series):
                """The id exactly as served (as a string), NA for a missing id."""
                return series.map(
                    lambda x: pd.NA if pd.isna(x) or str(x) == '' else str(x))

            def _cluster_key(series):
                """Spelling-insensitive id for rows with no exact match:
                101, 101.0, '101', '0101', ' 101 ', '101.0' -> '101'.  Unlike
                ``_normalize_v`` there is no float round trip, so a decimal
                ('12.5') or an id above 2**53 keeps its identity instead of
                colliding with another cluster's."""
                def _key(x):
                    if pd.isna(x):
                        return pd.NA
                    if isinstance(x, (int, np.integer)) and not isinstance(x, bool):
                        return str(int(x))
                    if isinstance(x, (float, np.floating)):
                        return str(int(x)) if float(x).is_integer() else repr(float(x))
                    s = str(x).strip()
                    if s == '':
                        return pd.NA
                    whole = re.fullmatch(r'([+-]?)(\d+)(?:\.0*)?', s)
                    if whole is None:
                        return s
                    digits = whole.group(2).lstrip('0') or '0'
                    return '-' + digits if whole.group(1) == '-' and digits != '0' else digits
                return series.map(_key)

            lookup = self._market_lookup(column)
            if lookup is None:
                index = idx_names.copy()
                index.insert(index.index('v') + 1, 'm')
                result = flat.assign(m=self.name).set_index(index)
                result.attrs = dict(df.attrs)
                return mark_country_market(result)
            labels = pd.DataFrame({'_t_key': lookup['t'].astype(str).to_numpy(),
                                   '_v_raw': _raw_v(lookup['v']).to_numpy(),
                                   '_v_key': _cluster_key(lookup['v']).to_numpy(),
                                   'm_cluster': lookup['m'].to_numpy()})
            keys = pd.DataFrame({'_t_key': flat['t'].astype(str).to_numpy(),
                                 '_v_raw': _raw_v(flat['v']).to_numpy(),
                                 '_v_key': _cluster_key(flat['v']).to_numpy()})
            m = pd.Series(pd.NA, index=range(len(flat)), dtype=object)
            # The exact id first; the spelling-insensitive key only for rows
            # the exact id left unlabelled, so '0101' never borrows '101''s
            # label when cluster_features has '0101' itself.
            for key in ('_v_raw', '_v_key'):
                need = m.isna().to_numpy()
                if not need.any():
                    break
                table_k = (labels[['_t_key', key, 'm_cluster']]
                           .dropna(subset=[key]).drop_duplicates())
                dup = table_k.duplicated(['_t_key', key], keep=False)
                if dup.any():
                    # One key, two labels.  Refuse only when a row being
                    # labelled here carries that key; elsewhere in the
                    # country it is not this call's business.
                    wanted = keys.loc[need, ['_t_key', key]].dropna().drop_duplicates()
                    clash = (table_k.loc[dup].merge(wanted, on=['_t_key', key])
                             .sort_values(['_t_key', key]))
                    if len(clash):
                        # Core does not choose between them.
                        raise pd.errors.MergeError(
                            f"{self.name}: market={asked!r}: cluster_features "
                            f"labels {clash[['_t_key', key]].drop_duplicates().shape[0]} "
                            f"(t, v) key(s) of this {table or 'table'} two or more "
                            f"ways once cluster ids are matched "
                            f"{'exactly' if key == '_v_raw' else 'ignoring spelling (leading zeros, a trailing .0)'}"
                            f", e.g. {clash.head(4).to_dict('records')}.")
                    table_k = table_k.loc[~dup]
                hit = keys.loc[need, ['_t_key', key]].merge(
                    table_k, on=['_t_key', key], how='left', validate='many_to_one')
                m.loc[need] = hit['m_cluster'].to_numpy()
            # object dtype, NA as pd.NA: the m the household path serves.
            flat['m'] = pd.Series(m.where(m.notna(), pd.NA).to_numpy(),
                                  index=flat.index, dtype=object)
            unlabelled = flat['m'].isna()
            if unlabelled.any():
                self._report_unlabelled_markets(flat, unlabelled, column=column, asked=asked,
                                                table=table, cluster_grain=True)
            new_idx = []
            for n in idx_names:
                new_idx.append(n)
                if n == 'v':
                    new_idx.append('m')
            result = flat.set_index(new_idx)
            result.attrs = dict(df.attrs)
            return result

        if 'i' not in flat.columns:
            # Neither a household key (the merge below) nor a cluster index
            # (above).  This used to surface as a bare KeyError: 'i' from the
            # merge when sample() carried the column (GH #1909 review).
            raise ValueError(
                f"{self.name}: market={asked!r} needs a household (i) or "
                f"cluster (v) index level to attach m to; "
                f"{table or 'this table'} has neither (index: {idx_names}).")

        # --- primary: HH-level lookup on (i, t) ---
        flat['m'] = pd.NA
        sample_labels = None
        sample_read_failed = False
        residence = self.name == 'Tanzania' and column in _TANZANIA_RESIDENCE_MARKETS
        if residence:
            if 'i' not in idx_names or 't' not in idx_names:
                raise ValueError(f"Tanzania: market={asked!r} needs i and t index levels.")
            flat['m'] = _tanzania_residence_market(self, flat, column, table)
        elif 'sample' in self.data_scheme:
            try:
                s = self.sample()
            except (OSError, DvcException) as exc:
                if 'v' not in flat.columns:
                    # The cluster lookup needs the input's existing identity.
                    raise
                # A source that cannot be fetched -> fall back to the wave-level
                # region scan, and say so: the label then comes from the cluster,
                # not the household.  Anything else is sample's own refusal or
                # bug and is not caught (GH #1546).
                warnings.warn(
                    f"{self.name}: market={asked!r} is attempting to label households from "
                    f"cluster_features, because sample() could not read a source "
                    f"({type(exc).__name__}: {exc}).",
                    SampleUnavailableWarning, stacklevel=2)
                s = None
                sample_read_failed = True
            if isinstance(s, pd.DataFrame) and column in s.columns:
                sample_labels = s[column]
                hh_lookup = sample_labels.rename('m_hh')
                if 'v' in hh_lookup.index.names:
                    hh_lookup = hh_lookup.droplevel('v')
                hh_lookup = hh_lookup[~hh_lookup.index.duplicated(keep='first')]
                flat = flat.merge(
                    hh_lookup, how='left', left_on=['i', 't'], right_index=True
                )
                # HH-level value takes priority; for rows where it's NA we
                # fall through to the cluster-level lookup below.
                flat['m'] = flat['m'].fillna(flat['m_hh'])
                flat = flat.drop(columns=['m_hh'])

        # --- fallback: cluster-level lookup on (t, v) for still-missing m ---
        missing = flat['m'].isna()
        # A missing residence cannot be filled from the sampling cluster or
        # the country, even for a slice with no recorded addresses (§4, #2591).
        needs_lookup = not residence and missing.any()
        lookup = self._market_lookup(column) if needs_lookup else None
        country_market = (needs_lookup and lookup is None and not sample_read_failed
                          and (sample_labels is None or not sample_labels.notna().any()))
        if country_market:
            flat['m'] = self.name
        elif lookup is not None:
            # Ensure v is available for the cluster-level merge.
            if 'v' not in flat.columns:
                if 'sample' in self.data_scheme:
                    df_with_v = self._join_v_from_sample(df)
                    # ``drop_duplicates`` on (i, t) is load-bearing for tables
                    # whose canonical index has more levels than (i, t) --
                    # e.g. ``shocks`` (one row per (i, t, Shock)) or any
                    # future table with similar shape.  Without it, a tall
                    # input frame produces *k* identical (i, t, v) rows for
                    # a HH-period with *k* extra-level rows, and the merge
                    # below becomes a Cartesian product yielding *k^2* output
                    # rows per HH-period.  See GH #266 for the worked example
                    # (Uganda shocks: 14,457 rows -> 27,268 with 12,812 dup).
                    # The parallel logic in ``_location_lookup`` already
                    # carries the same dedup; this restores the symmetry.
                    v_lookup = (df_with_v.reset_index()[['i', 't', 'v']]
                                .drop_duplicates(subset=['i', 't']))
                    flat = flat.merge(v_lookup, on=['i', 't'], how='left')
                else:
                    warnings.warn(
                        f"_add_market_index: {missing.sum()} row(s) have NaN "
                        f"{column!r} at HH level and v is unavailable for "
                        f"cluster-level fallback on {self.name}"
                    )
            if 'v' in flat.columns:
                lookup = lookup.copy()
                flat['t'] = flat['t'].astype(str)
                flat['v'] = _normalize_v(flat['v'])
                lookup['t'] = lookup['t'].astype(str)
                lookup['v'] = _normalize_v(lookup['v'])
                lookup = lookup.rename(columns={'m': 'm_cluster'})
                flat = flat.merge(lookup, on=['t', 'v'], how='left')
                flat['m'] = flat['m'].fillna(flat['m_cluster'])
                flat = flat.drop(columns=['m_cluster'])

        # KEEP the rows no source could label (m stays NA) and say so.  This
        # used to be ``flat.dropna(subset=['m'])`` -- a silent deletion on
        # every market= call; see _report_unlabelled_markets.
        unlabelled = flat['m'].isna()
        if unlabelled.any():
            self._report_unlabelled_markets(flat, unlabelled, column=column, asked=asked,
                                            table=table)

        # Household frame: drop the cluster index (v); m supersedes it and i
        # still identifies the row.  (A cluster-grain frame returned above.)
        if 'v' in idx_names:
            idx_names = [n for n in idx_names if n != 'v']
        if 'v' in flat.columns:
            flat = flat.drop(columns=['v'])
        # Insert m after t to match cfe convention (i, t, m, ...)
        new_idx = []
        for n in idx_names:
            new_idx.append(n)
            if n == 't':
                new_idx.append('m')
        if 'm' not in new_idx:
            new_idx.append('m')
        result = flat.set_index(new_idx)
        # Kept deliberately, though `set_index` PRESERVES attrs on the pinned
        # pandas 3.0.2 (single input -- nothing to disagree with; see the
        # measured table in CLAUDE.md).  It was load-bearing under 2.x and
        # costs nothing now; removing it would re-arm the `id_converted`
        # double-walk the moment this grows a second input.
        result.attrs = dict(df.attrs)
        return mark_country_market(result) if country_market else result

    def _report_unlabelled_markets(self, flat: pd.DataFrame,
                                   unlabelled: pd.Series, *, column: str,
                                   table: str | None,
                                   asked: str | None = None,
                                   cluster_grain: bool = False) -> None:
        """Report the rows ``_add_market_index`` kept with ``m`` NA.

        Reuses Site I's family (``null_index_audit``, GH #847) rather than
        minting a fourth lever: an NA ``m`` is a NaN key on an index level --
        the level this call just minted -- and Site I cannot see it, because
        it runs in ``_finalize_result`` *before* ``market=`` is applied.  So:
        ``NullIndexKeyWarning`` by default, ``NullIndexKeyError`` under
        ``LSMS_READ_STRICT``, and the report is filed in the Site I ledger
        with ``site='market-index'``, read back through
        ``null_index_reports(country=, table=)``.  One report per call; the
        per-wave counts are rows and distinct ``(i, t)`` households.

        ``cluster_grain`` (GH #1909): the frame is keyed by ``v`` with no
        ``i`` and was labelled from ``cluster_features`` alone, so the message
        names that source and that fix only, and no household count is taken.

        ``asked`` is the ``market=`` the caller typed, where it differs from
        *column* (``_RENAMED_MARKETS``).
        """
        asked = asked or column
        t = flat.loc[unlabelled, 't'].astype(str)
        rows_by_wave = {str(w): int(n) for w, n in t.value_counts().sort_index().items()}
        hh_by_wave = None
        if 'i' in flat.columns and not cluster_grain:
            hh = flat.loc[unlabelled, ['i']].assign(t=t).drop_duplicates()
            hh_by_wave = {str(w): int(n)
                          for w, n in hh['t'].value_counts().sort_index().items()}
        n_rows = int(unlabelled.sum())
        tname = table or '?'
        report = {
            'site': 'market-index',
            'country': self.name,
            'table': tname,
            'column': column,
            'rows': int(len(flat)),
            'findings': [{'level': 'm', 'n_nan': n_rows, 'waves': rows_by_wave,
                          'households': hh_by_wave}],
        }
        existing = _NULL_INDEX_LEDGER.setdefault((self.name, tname), [])
        if report not in existing:
            existing.append(report)
        per_wave = '; '.join(
            f"{w}: {rows_by_wave[w]:,} row(s)"
            + (f" / {hh_by_wave.get(w, 0):,} household(s)" if hh_by_wave else '')
            for w in rows_by_wave)
        if cluster_grain:
            msg = (
                f"{self.name}/{tname}(market={asked!r}): {n_rows:,} of "
                f"{len(flat):,} row(s) have no {column!r} label in "
                f"cluster_features() for their (t, v) -- {per_wave}. This "
                f"table's unit is the cluster, so it is labelled from "
                f"cluster_features() alone, never from sample(). They are "
                f"KEPT with m=NA. Any groupby on 'm' with pandas' default "
                f"dropna=True -- yours, or cfe's -- will still drop them; pass "
                f"dropna=False to keep them. The fix is country-level wiring: "
                f"give these clusters a {column!r} in cluster_features(), or, "
                f"if this table's v is not cluster_features' v, map it there. "
                f"Reports: lsms_library.null_index_audit.null_index_reports("
                f"country=, table=), site='market-index'. Set "
                f"LSMS_READ_STRICT=1 to make this fatal."
            )
        elif self.name == 'Tanzania' and column in _TANZANIA_RESIDENCE_MARKETS:
            names = "both region and district" if column == 'ResidenceDistrict' else "region"
            msg = (
                f"{self.name}/{tname}(market={asked!r}): {n_rows:,} of "
                f"{len(flat):,} row(s) have no {column!r} market for their "
                f"(i, t) -- {per_wave}. They are KEPT with m=NA. "
                "Only 2008-09 uses the sampled cluster. Later rounds require "
                f"{names} from household_residence(). "
                "Grouping by 'm' with the default dropna=True will drop "
                "them. Use dropna=False to keep them. "
                "Reports: lsms_library.null_index_audit.null_index_reports("
                "country=, table=), site='market-index'. Set "
                "LSMS_READ_STRICT=1 to make this fatal."
            )
        else:
            msg = (
                f"{self.name}/{tname}(market={asked!r}): {n_rows:,} of "
                f"{len(flat):,} row(s) have no {column!r} label in sample() or in "
                f"cluster_features() for their (t, v) -- {per_wave}. They are KEPT "
                f"with m=NA. Any groupby on "
                f"'m' with pandas' default dropna=True -- yours, or cfe's -- will "
                f"still drop them; pass dropna=False to keep them. The fix is "
                f"country-level wiring: give these households a {column!r} in "
                f"sample() or their cluster a cluster_features row. Reports: "
                f"lsms_library.null_index_audit.null_index_reports(country=, "
                f"table=), site='market-index'. Set LSMS_READ_STRICT=1 to make "
                f"this fatal."
            )
        if _null_index_strict():
            # NullIndexKeyError subclasses RuntimeError.  The derived-path
            # handlers re-raise a subclass (_GENERIC_BUILD_FAILURES, GH #1532),
            # and all three _add_market_index call sites sit outside them.
            raise NullIndexKeyError(msg)
        _warn_caller(msg, NullIndexKeyWarning)

    def _location_lookup(self) -> pd.DataFrame:
        """
        Return a cached lookup table that maps (i, t) -> m so tables missing the
        region index can inherit it from other_features.
        """

        cache = getattr(self, "_location_level_cache", None)
        if isinstance(cache, pd.DataFrame):
            return cache
        if cache is False:
            raise RuntimeError(getattr(self, "_location_lookup_error", "Location metadata unavailable."))

        if getattr(self, "_location_lookup_inflight", False):
            raise RuntimeError("Location lookup already in progress.")

        location_path = data_root(self.name) / "var" / "other_features.parquet"
        build_location = True
        if location_path.exists():
            build_location = False
            source_path = self.file_path / 'var' / 'other_features.parquet'
            sidecar = location_path.with_name(location_path.name + '.dvc')
            source_sidecar = source_path.with_name(source_path.name + '.dvc')
            if (location_path.is_symlink()
                    or location_path.resolve() != data_root().resolve() / self.name / 'var' / 'other_features.parquet'
                    or location_path.resolve().is_relative_to(countries_root().resolve())
                    or sidecar.exists() or sidecar.is_symlink()
                    or source_sidecar.exists() or source_sidecar.is_symlink()
                    or (source_path.exists() and location_path.samefile(source_path))):
                location_df = get_dataframe(location_path)
            else:
                location_df, error, observed = _read_managed_parquet_cache(
                    location_path, open_errors=(FileNotFoundError,),
                    check_null=True, engine='pyarrow')
                if error is not None:
                    if observed is not None:
                        _reject_unreadable_cache(location_path, observed, error,
                                                 source_candidate=source_path)
                    build_location = True
        if build_location:
            self._location_lookup_inflight = True
            try:
                location_df = self.other_features()
            finally:
                self._location_lookup_inflight = False

        if not isinstance(location_df, pd.DataFrame) or location_df.empty:
            self._location_level_cache = False
            self._location_lookup_error = "other_features returned no data."
            raise RuntimeError(self._location_lookup_error)

        if not isinstance(location_df.index, pd.MultiIndex) or "m" not in location_df.index.names:
            self._location_level_cache = False
            self._location_lookup_error = "other_features is missing the 'm' index."
            raise RuntimeError(self._location_lookup_error)

        index_frame = location_df.index.to_frame(index=False)
        if "i" not in index_frame.columns:
            if "j" in index_frame.columns:
                index_frame = index_frame.rename(columns={"j": "i"})
        if "i" not in index_frame.columns:
            self._location_level_cache = False
            self._location_lookup_error = "Unable to identify household id column in other_features index."
            raise RuntimeError(self._location_lookup_error)

        mapping = index_frame[["i", "t", "m"]].drop_duplicates(subset=["i", "t"])
        self._location_level_cache = mapping
        return mapping

    def _augment_index_from_related_tables(
        self,
        df: pd.DataFrame,
        scheme_entry: dict[str, Any] | None,
        wave: str | None,
    ) -> pd.DataFrame:
        """
        Attach missing index levels (currently 'm') by borrowing metadata from
        related tables such as other_features.
        """

        declared = _declared_index_levels(scheme_entry)
        if not declared or "m" not in declared:
            return df

        if not isinstance(df.index, pd.MultiIndex):
            return df

        current_names = [name for name in df.index.names if name is not None]
        if "m" in current_names:
            return df

        df_reset = df.reset_index()
        if "t" not in df_reset.columns:
            if wave is None:
                return df
            df_reset["t"] = wave

        household_col = next((candidate for candidate in ("i", "j", "household_id") if candidate in df_reset.columns), None)
        if household_col is None:
            return df

        try:
            lookup = self._location_lookup()
        except RuntimeError as exc:
            raise KeyError(f"Missing spatial index 'm' and unable to derive it: {exc}") from exc

        join_lookup = lookup
        if household_col != "i":
            join_lookup = lookup.rename(columns={"i": household_col})

        merged = df_reset.merge(
            join_lookup[[household_col, "t", "m"]],
            on=[household_col, "t"],
            how="left",
        )

        if merged["m"].isna().any():
            missing_pairs = merged.loc[merged["m"].isna(), [household_col, "t"]].drop_duplicates()
            sample = missing_pairs.head().to_dict("records")
            warnings.warn(
                f"Missing region metadata for {len(missing_pairs)} households while materializing {household_col}/m; sample={sample}"
            )

        return merged.set_index(df.index.names)
    

    def _apply_categorical_mappings(self, df: pd.DataFrame,
                                    protect_u_sentinels: bool = False,
                                    labels: dict | None = None) -> pd.DataFrame:
        """Auto-apply categorical mappings where table names match columns or indices.

        For each column or index level in *df*, check whether
        ``self.categorical_mapping`` contains a table with the same name
        (case-insensitive).  If the table has a ``Preferred Label``
        column, build a replacement dictionary from its key column
        (:func:`_categorical_key_column`: the table's ``#+key:``, else the
        first non-reserved column) → ``Preferred Label`` and apply it.

        ``protect_u_sentinels`` (GH #361): when True, the country
        ``#+name: u`` table is not allowed to remap the framework's reserved
        ``u`` conversion sentinels (:data:`_RESERVED_U_SENTINELS` — ``'kg'``,
        ``'Value'``).  Set for *derived* food tables (food_quantities /
        food_prices), whose ``u`` level carries the lowercase ``'kg'`` tag
        produced by the kg conversion.  A country whose table happens to map
        e.g. ``kg → Kg`` (Burkina, to unify raw food_acquired spellings)
        would otherwise corrupt that sentinel, so cross-country
        ``xs('kg', level='u')`` silently misses it.  food_acquired itself
        passes ``protect_u_sentinels=False`` so its raw unit-label
        canonicalization is unaffected.

        ``labels`` (GH #682) selects a DIFFERENT label column of the matching
        table for named targets: ``{'Rural': 'Settlement'}`` resolves each raw
        ``Rural`` code to the table's ``'Settlement Label'`` column instead of
        its ``'Preferred Label'``.  The key column is unchanged -- it is still
        the raw code -- so this is information-preserving in a way no
        output-side rename can be (see the module-level note above
        ``_LABEL_SELECTION``).  ``None`` (the default) is the historical
        behaviour, byte for byte.
        """
        attrs = dict(getattr(df, "attrs", {}) or {})
        # Case-insensitive, mirroring the table-name dispatch below.
        wanted = {str(k).lower(): v for k, v in (labels or {}).items()}
        cat_maps = self.categorical_mapping
        if not cat_maps:
            if wanted:
                raise LabelUnavailableError(
                    f"{self.name!r} curates no categorical_mapping tables at "
                    f"all, so it cannot honour labels={labels!r}")
            return df

        # Build case-insensitive lookup
        lower_lookup = {name.lower(): name for name in cat_maps}

        def _resolve_target(table: pd.DataFrame, variant: str,
                            table_name: str) -> str:
            """Column of *table* holding the requested label *variant*.

            Same resolution rule as :meth:`_relabel_j`: ``'X Label'`` first,
            then a bare ``'X'``.
            """
            candidate = f"{variant} Label"
            if candidate in table.columns:
                return candidate
            if variant in table.columns:
                return variant
            available = [c for c in table.columns if c != "Preferred Label"]
            # Country curates the table but not THIS label column -> missing
            # curation, degradable by Feature (mirrors _relabel_j).
            raise LabelUnavailableError(
                f"Column {candidate!r} not in categorical_mapping table "
                f"{table_name!r} on {self.name!r}; available: {available}")

        def _build_replace_dict(table: pd.DataFrame, *,
                                drop_keys: set | None = None,
                                target: str = "Preferred Label") -> dict | None:
            if "Preferred Label" not in table.columns:
                return None
            # The key column comes from the one resolver (GH #928): the
            # table's ``#+key:`` if it declares one, else "the first column
            # that is neither reserved nor the requested variant".  Excluding
            # *target* is a provable no-op when target IS 'Preferred Label'
            # (the default path); it matters only for a multi-label table
            # whose variant column precedes its code column, where keying on
            # the target would map every value to itself.  NOTE: for an
            # UNDECLARED table the ordering is still load-bearing -- see the
            # test ``test_source_cols_ordering_is_the_key_column``; a
            # ``#+key:`` line is what takes it out of play.
            source = _categorical_key_column(table, exclude=(target,))
            if source is None:
                return None
            # A missing source key cannot label a missing observation. Keep
            # null targets and nonmissing literal keys (including 'nan').
            rdict = table.dropna(subset=[source]).set_index(source)[target].to_dict()
            # Numeric-code tables (e.g. a `Code` column 1, 2, 3) don't match
            # data that arrives as float-strings ('1.0') -- the documented
            # "format_id is applied to idxvars but not myvars" gotcha, which
            # leaks raw unit codes into food_acquired's `u` level (GH #223
            # Layer 2).  Additively register int/float-string variants of
            # every integer-valued key so '1', '1.0' both resolve.  Purely
            # additive: existing keys win, non-numeric labels are untouched.
            rdict = _augment_numeric_code_keys(rdict)
            if drop_keys:
                # Never remap a reserved sentinel (e.g. the 'kg' conversion
                # tag) away from itself.
                rdict = {k: v for k, v in rdict.items() if k not in drop_keys}
            return rdict

        def _target_for(name: str, key: str | None) -> str | None:
            """Label column to apply for frame element *name*, or None to skip.

            Raises for the requested-but-uncurated cases, with the same
            taxonomy as :meth:`_relabel_j`.
            """
            variant = wanted.get(name.lower())
            if variant is None:
                return "Preferred Label" if key is not None else None
            if key is None:
                # No mapping table of this name at all -> missing curation.
                raise LabelUnavailableError(
                    f"No categorical_mapping table named {name!r} on "
                    f"{self.name!r}, so labels={{{name!r}: {variant!r}}} "
                    f"cannot be honoured")
            table = cat_maps[key]
            if "Preferred Label" not in table.columns:
                # Malformed: the table exists but has no canonical column, so
                # nothing anchors the variant.  Loud, not degradable.
                raise KeyError(
                    f"categorical_mapping table {key!r} on {self.name!r} has "
                    f"no 'Preferred Label' column; cannot select "
                    f"labels={variant!r}")
            return _resolve_target(table, variant, key)

        def _dict_for(name: str, key: str, target: str) -> dict | None:
            drop = (_RESERVED_U_SENTINELS
                    if (protect_u_sentinels and name == 'u') else None)
            rdict = _build_replace_dict(cat_maps[key], drop_keys=drop,
                                        target=target)
            if rdict is None and target != "Preferred Label":
                raise KeyError(
                    f"categorical_mapping table {key!r} on {self.name!r} has "
                    f"no key column left once 'Preferred Label' and "
                    f"{target!r} are excluded (columns: "
                    f"{list(cat_maps[key].columns)})")
            return rdict

        # Apply to columns
        for col in df.columns:
            key = lower_lookup.get(col.lower())
            target = _target_for(col, key)
            if target is None:
                continue
            rdict = _dict_for(col, key, target)
            if rdict:
                df[col] = _strip_string_values(df[col]).replace(rdict)

        # Apply to index levels
        if isinstance(df.index, pd.MultiIndex):
            for level_name in df.index.names:
                if level_name is None:
                    continue
                key = lower_lookup.get(level_name.lower())
                target = _target_for(level_name, key)
                if target is None:
                    continue
                rdict = _dict_for(level_name, key, target)
                if rdict:
                    df = df.rename(index=rdict, level=level_name)

        # rename() builds a new object; keep attrs (notably id_converted, whose
        # loss makes id_walk double-apply on transitive panel chains -- see
        # CLAUDE.md "Panel ID Transitive Chains and the attrs Flag").
        df.attrs = attrs
        return df

    def _relabel_j(self, df: pd.DataFrame, labels: str | None, *, reaggregate: bool,
                   level: str = 'j') -> pd.DataFrame:
        """Rename the ``j`` index level using a column of the country's food label table.

        *level* names the level to relabel when a table spells ``j``
        differently: ``crop`` on ``crop_production`` / ``plot_inputs``, the
        country spelling ``Index Info: level_aliases`` maps to ``j`` (GH #1964,
        ruling 2026-12-21).  The contract below is unchanged; only the level
        it is applied to moves, and the reports still speak of ``j`` values.

        **Accepted values** (GH #787).  A trailing ``' Label'`` is stripped
        first, so ``'Aggregate Label'`` and ``'Aggregate'`` are one request
        and ``'Preferred Label'`` is the same deliberate no-op as
        ``'Preferred'`` / ``None`` -- it used to survive only by accident
        (``table[['Preferred Label', 'Preferred Label']]`` is a duplicate-
        column frame whose ``zip`` iterated column NAMES, so the rename was
        an identity ``{'Preferred Label': 'Preferred Label'}``).  Any other
        value ``X`` resolves to the column ``'X Label'`` (first) or bare
        ``'X'`` of ``food_items`` / ``harmonize_food`` under
        :attr:`categorical_mapping`, keyed on ``'Preferred Label'`` (the
        served ``j``).  So every TEXT column of the crosswalk that is
        well-defined on the served ``Preferred Label`` values is selectable
        -- e.g. ``'Demand'`` on Nigeria, ``'GD Category'`` on Malawi,
        ``'FTC'`` on Tanzania -- not only ``'Aggregate'``; the bare fallback
        is documented in
        ``.claude/skills/add-feature/food-acquired/aggregate-labels/SKILL.md``.
        A **numeric** column (``Code``, ``FTC Code``, ``FDC ID``, a float
        year column) is NOT a label and is refused with
        :class:`LabelUnavailableError`: it would silently turn the ``str``
        ``j`` level into integers (Uganda ``labels='Code'`` served
        ``[101, 141, 1082]``).  Read the codes off
        ``Country.categorical_mapping['harmonize_food']`` instead.

        **A ``j`` the column does not label passes through unrenamed** --
        ``rename`` leaves non-matches alone -- and that is REPORTED, never
        silent: the count, row share and examples go on
        ``result.attrs['labels_unmatched']`` with a
        :class:`LabelPassThroughWarning` (fatal under ``LSMS_LABELS_STRICT``).
        Measured in GH #787, Ethiopia ``labels='2011-12'`` left 51 of 76
        served foods unrenamed, carrying 46.6% of expenditure, with row
        count and total identical to the default read.  The report is taken
        BEFORE the ``reaggregate`` sum, which is the irreversible step.
        A cell holding ``x`` or ``---`` is a missing label, like a blank cell
        (maintainer ruling, 2026-12-23): Mali's wave columns mark with them the
        waves an item does or does not occur in, so ``labels='2018-19'`` on
        Mali serves the Preferred view with every food reported unrenamed.

        **A Preferred Label with MORE THAN ONE distinct target** in the
        column is REFUSED unconditionally with :class:`LabelAmbiguousError`
        (GH #787 / #926, maintainer ruling 2026-12-27, superseding R15 (a)):
        scalar ``labels=`` relabels an already-harmonised ``j`` axis keyed by
        ``Preferred Label``, so the requested column must be a well-defined
        function of the *served* ``Preferred Label`` values (e.g.
        ``'Aggregate'``, ``'Demand'``, ``'GD Category'``).  Inverting a
        many-to-one raw or per-wave column (Niger ``'Original'``, Mali
        ``'Code'``, Nigeria ``'2016Q1'``) or serving an uncurated bucket
        collision by arbitrary table row order cannot recover per-row raw
        labels and is refused; ``err.report`` carries the structured
        conflict summary.  Conflicts confined to unserved ``Preferred Label``
        rows remain silent.
        """
        if isinstance(labels, str):
            labels = labels.removesuffix(' Label')
        if labels in (None, 'Preferred'):
            return df
        if not isinstance(df, pd.DataFrame) or level not in (df.index.names or []):
            # Stays a PLAIN KeyError while the dict form's absent-target case
            # degrades (see _assert_label_targets_present).  The two look alike
            # and are not:
            #
            #   * a DICT names its target, and the target it names is typically
            #     an OPTIONAL column -- `Rural` is explicitly not `required` on
            #     `sample` (data_info.yml).  Its absence is a coverage fact
            #     about that country: missing curation, degradable.
            #   * a SCALAR names no target; `j` is implicit, and it is implicit
            #     because the caller is asking for a FOOD relabel.  `j` is
            #     required on every table that has one, so a food table without
            #     `j` is a structural defect of the frame, not a country that
            #     never curated something.  Degrading would drop it from a
            #     Feature assembly with a "no such label" warning that names
            #     the wrong cause.
            #
            # This branch is also near-unreachable in practice: the registered
            # -table path guards the call with `if 'j' in result.index.names`,
            # and the derived-food path only reaches it for tables that have
            # `j` by construction.  It is a defensive guard, and weakening a
            # defensive guard to match an unrelated case buys nothing.
            raise KeyError(
                f"Cannot apply labels={labels!r}: result has no {level!r} index level"
            )
        cat_maps = self.categorical_mapping or {}
        table = cat_maps.get('food_items')
        if table is None:
            table = cat_maps.get('harmonize_food')
        if table is None:
            # Country never curated a food-label table -> it cannot honour the
            # relabel.  LabelUnavailableError (a KeyError subclass) lets Feature
            # degrade gracefully while direct callers still catch KeyError.
            raise LabelUnavailableError(
                f"No food label table ('food_items' or 'harmonize_food') "
                f"on {self.name!r} for labels={labels!r}"
            )
        if 'Preferred Label' not in table.columns:
            # Malformed table (has a food-label table but no key column) -> a
            # genuine data defect, NOT a missing-curation case.  Plain KeyError
            # so it surfaces loudly rather than being degraded-over by Feature.
            raise KeyError(
                f"Food label table on {self.name!r} has no 'Preferred Label' column"
            )
        target = f"{labels} Label" if f"{labels} Label" in table.columns else labels
        if target not in table.columns:
            available = [c for c in table.columns if c != 'Preferred Label']
            # Country curates a food-label table but not THIS label column
            # (e.g. labels='Aggregate' against an EHCVM 'Original Label'-only
            # table) -> missing curation, degradable by Feature.
            raise LabelUnavailableError(
                f"Column {target!r} not in food label table on {self.name!r}; "
                f"available: {available}"
            )
        if pd.api.types.is_numeric_dtype(table[target]):
            # A code column is a JOIN KEY, not a label variant: renaming `j`
            # with it changes the level's dtype from str to int64/float64 and
            # nothing downstream (Feature's concat, the `j`-keyed derived
            # tables) expects that.  Int AND float: `FTC Code`, `FDC ID` and
            # the EthiopiaRHS / Panama year columns parse as float64 codes.
            # LabelUnavailableError, not a plain KeyError, so a cross-country
            # call degrades with ONE aggregated warning (the same class a
            # typo of the variant name already gets).  No escape hatch: the
            # scalar `labels=` has no second channel, and the codes are one
            # attribute read away.
            text_cols = [c for c in table.columns
                         if c != 'Preferred Label'
                         and not pd.api.types.is_numeric_dtype(table[c])]
            raise LabelUnavailableError(
                f"labels={labels!r} on {self.name!r} names the NUMERIC column "
                f"{target!r} of its food label table, which is a code, not a "
                f"label (relabelling 'j' with it would change the level's "
                f"dtype to {table[target].dtype}); label columns: {text_cols}. "
                f"Read the codes off Country.categorical_mapping directly."
            )
        # A food the requested column does not label must keep its Preferred
        # Label -- that is what the historical `.dropna()` was for.  `.dropna()`
        # alone does NOT achieve it: `all_dfs_from_orgfile` returns EMPTY
        # STRINGS for blank org cells, not NaN, so in a table whose blanks parse
        # that way every unlabelled food was renamed to `''` -- and because
        # food_expenditures / food_quantities call this with `reaggregate=True`,
        # they were then SUMMED into a single unnamed `j` bucket.  Measured on
        # GhanaLSS `labels='1987-88'`: 129 SERVED foods collapsed into one `''`
        # bucket over 55,314 rows (6.2%), with Expenditure conserved -- so
        # nothing was lost, it was silently merged, which is worse than an
        # error and indistinguishable from a real category in the result.
        #
        # Three counts differ and only the third is "foods merged": 146 blank
        # crosswalk ROWS -> 142 distinct Preferred Labels mapped to `''` -> 129
        # of those that actually appear in the served frame.  An earlier version
        # of this comment quoted the row count as the food count.
        #
        # 13 (country, column) pairs corpus-wide -- GhanaLSS all 8, GhanaSPS 4,
        # Panama 1; worst GhanaLSS `1988-89` 143 and GhanaSPS `FCT Label` 77.
        # Mali is NOT among them: its blanks are real NaN that `.dropna()`
        # always caught, and the one row per column that looked affected was a
        # blank-Preferred-Label row keying `'' -> ''`.  It bit exactly where
        # `.dropna()` had nothing to catch: GhanaLSS's wave columns carry 0 NaN
        # and 146 empty strings, Mali's carry 127 real NaN.
        #
        # Blank is treated as absent on BOTH sides: a blank key is not a food
        # label to rename FROM, any more than a blank value is one to rename TO.
        # (Those blank-key rows are themselves a parse artefact -- Mali's `| #
        # ...` comment rows and GhanaSPS's trailing padding rows are read as
        # data by `all_dfs_from_orgfile`.)
        #
        # THIRD BEHAVIOUR, deliberate: `to_dict()` was last-wins over all rows
        # including blank ones, so a Preferred Label duplicated with a real
        # label early and a blank later served `''`.  Filtering before the dict
        # makes the real label from the sibling row win -- 6 served foods under
        # `1987-88` (`Rice`, `Sugar`, `Cassava (flour)`, ...).  That follows the
        # `.dropna()` principle (a real-then-NaN duplicate always served the
        # real one) but it is NOT "keeps its Preferred Label", so it is stated
        # here and pinned by test_relabel_j_duplicate_label_prefers_the_real_row.
        #
        # This costs NO cache invalidation -- measured, 0 of 119 country table
        # hashes.  NOT because `_finalize_result` is in `_EXCLUDED_CALLABLES`:
        # `_relabel_j` is not reached from there at all, but from the generated
        # accessor in `Country.__getattr__` (:5015, :5083), AFTER
        # `_aggregate_wave_data` has returned.  It is free because no
        # `@build_transform`-tagged callable references it.  Moving this call
        # INTO `_finalize_result` would change that.
        #
        # GH #787 covers the neighbouring case (a `j` absent from the dict
        # passing through unrenamed); this is a `j` PRESENT in it and mapped to
        # nothing.  Reproducer: slurm_logs/relabel_j_empty_string/.
        columns = ['Preferred Label', target]
        pairs = table[columns].dropna()
        # Some waves already serve names outside the raw survey dictionary.
        # A missing Original Label in that dictionary can turn into a real
        # crop when pandas maps null keys. Add these pairs only at relabelling
        # time, before the same ambiguity and missing-label checks (GH #2654).
        supplement = cat_maps.get('food_label_supplement')
        if target == 'Aggregate Label' and supplement is not None:
            pairs = pd.concat([pairs, supplement[columns].dropna()], ignore_index=True)
        # A marker (`x`, `---`) is a missing label like a blank (ruling
        # 2026-12-23): the food keeps its Preferred Label and is reported.
        kept_pairs = [(k, v) for k, v in zip(pairs['Preferred Label'], pairs[target])
                      if str(k).strip() != '' and not _is_missing_label(v)]
        # dict() of the pairs is last-row-wins, exactly as the comprehension
        # it replaces; the pairs are kept so the ambiguity audit below sees
        # every target, not only the winner (GH #787 item 1).
        rdict = dict(kept_pairs)
        # GH #787 finding 2: `rename` leaves a `j` absent from `rdict`
        # exactly as it was, so the served axis can be two vocabularies on
        # one level -- and under reaggregate=True an unmatched `j` that
        # string-collides with a target value is SUMMED into it.  Count the
        # pass-through here, where both operands exist and before the
        # irreversible sum.  A NaN `j` is a null-key concern (Site I, GH
        # #847), not an unlabelled food, and is not counted.  A blank
        # crosswalk cell (filtered above, GH #925) now shows up here as
        # unmatched, which is the right place for it to show.
        keys_list = [k for k, _ in kept_pairs]
        targets_list = [v for _, v in kept_pairs]
        level_vals = df.index.get_level_values(level)
        # GH #787 (ruling 2026-12-27): a served Preferred Label with more than
        # one distinct target in `target` raises LabelAmbiguousError
        # unconditionally.  Under LSMS_LABELS_STRICT=1, run the pass-through
        # check first so an unmatched label still raises LabelPassThroughError
        # before ambiguity; otherwise check ambiguity first so a refused call
        # does not emit a dead LabelPassThroughWarning.
        if _labels_strict():
            unmatched_report = _audit_label_pass_through(
                level_vals, rdict,
                country=self.name, labels=labels, column=target)
            _audit_label_ambiguity(
                level_vals, keys_list, targets_list, rdict,
                country=self.name, labels=labels, column=target)
        else:
            _audit_label_ambiguity(
                level_vals, keys_list, targets_list, rdict,
                country=self.name, labels=labels, column=target)
            unmatched_report = _audit_label_pass_through(
                level_vals, rdict,
                country=self.name, labels=labels, column=target)
        result = df.rename(index=rdict, level=level)
        if reaggregate:
            numeric = result.select_dtypes(include='number')
            if not numeric.empty:
                result = numeric.groupby(list(result.index.names), dropna=False).sum(min_count=1)
        # Carry attrs across the rename / groupby: a performance hint
        # so id_converted survives and _finalize_result can skip a
        # redundant id_walk.  Idempotence in id_walk makes this
        # non-load-bearing for correctness; see _join_v_from_sample
        # above and tests/test_id_walk.py.
        result.attrs = dict(df.attrs)
        if unmatched_report is not None:
            # After the attrs copy, or the groupby path would overwrite it.
            result.attrs['labels_unmatched'] = unmatched_report
        return result

    def _aggregate_asset_labels(self, df: pd.DataFrame) -> pd.DataFrame:
        """Return the Value-only asset view at the requested coarse label grain."""
        from .feature import _ADDITIVE_MEASURE_COLUMNS, _numeric_additive_operands

        columns = list(_ADDITIVE_MEASURE_COLUMNS['assets'])
        currency_column = CURRENCY_LEVEL in df.columns
        kept = columns + ([CURRENCY_LEVEL] if currency_column else [])
        if not len(df):
            # A served zero-row answer does not need a crosswalk or new data.
            result = df.reindex(columns=kept)
            for column in columns:
                if column not in df.columns:
                    result[column] = pd.Series(index=df.index, dtype="Float64")
            result.attrs = dict(df.attrs)
            return result

        names = df.index.names
        if 'j' not in names or None in names or len(set(names)) != len(names):
            raise KeyError("Cannot aggregate asset labels without a named 'j' index")
        if 'Value' not in df.columns:
            required = _required_scheme_columns(self._materialization_entry('assets'))
            if 'Value' in required:
                raise KeyError(
                    f"{self.name}/assets: required column 'Value' is missing from the result")
            raise LabelUnavailableError(
                f"{self.name}/assets: labels='Aggregate' requires a 'Value' column, "
                "which this result does not provide")
        table = (self.categorical_mapping or {}).get('harmonize_assets')
        if table is None:
            raise LabelUnavailableError(
                f"No asset label table ('harmonize_assets') on {self.name!r}")
        if 'Preferred Label' not in table.columns:
            raise KeyError(f"Asset label table on {self.name!r} has no 'Preferred Label' column")
        target = 'Aggregate Label' if 'Aggregate Label' in table.columns else 'Aggregate'
        if target not in table.columns:
            raise LabelUnavailableError(
                f"Asset label table on {self.name!r} has no 'Aggregate Label' column")

        # Key on the served Preferred label, not on an original survey label
        # no longer present at this read-path stage (ledger #1710, sec. 4).
        rdict: dict[str, str] = {}
        for preferred, aggregate in table[['Preferred Label', target]].dropna().itertuples(
                index=False, name=None):
            if not str(preferred).strip() or _is_missing_label(aggregate):
                continue
            if not isinstance(preferred, str) or not isinstance(aggregate, str):
                raise ValueError(f"Asset label table on {self.name!r} requires text labels")
            if preferred in rdict and rdict[preferred] != aggregate:
                raise ValueError(
                    f"Conflicting Aggregate labels for {preferred!r} on {self.name!r}")
            rdict[preferred] = aggregate
        if not rdict:
            raise LabelUnavailableError(
                f"Asset label table on {self.name!r} has no usable Aggregate labels")

        j_values = df.index.get_level_values('j')
        seen = set(j_values.dropna().unique())
        targets = {rdict[label] for label in seen if label in rdict}
        if targets.intersection(seen.difference(rdict)):
            # Food's pass-through policy cannot make this collision safe: a
            # single j would describe two different concepts on this axis.
            raise ValueError(
                f"An unmapped asset label on {self.name!r} also names an Aggregate group")
        unmatched = _audit_label_pass_through(
            j_values, rdict, country=self.name, labels='Aggregate', column=target)

        # Only Value is additive. Do not present a selected item Age, Quantity
        # or Purchase Price as if it described the bucket (ledger #1710, sec. 5).
        if currency_column and CURRENCY_LEVEL in names:
            raise ValueError("Aggregate assets cannot carry currency as both a column and an index")
        result = df[kept].rename(index=rdict, level='j')
        if currency_column:
            result = result.set_index(CURRENCY_LEVEL, append=True)
        if not result.index.is_unique:
            result = _numeric_additive_operands(result, columns, 'Aggregate assets')
            result = result.groupby(level=list(result.index.names), dropna=False,
                                    sort=False, observed=True).sum(min_count=1)
        if currency_column:
            result = result.reset_index(CURRENCY_LEVEL)
            if not result.index.is_unique:
                raise ValueError("Aggregate assets cannot combine currencies on the same key")
            result = result[kept]
        result.attrs = dict(df.attrs)
        if unmatched is not None:
            result.attrs['labels_unmatched'] = unmatched
        return result

    def _finalize_result(self, df: Any, scheme_entry: dict[str, Any], method_name: str,
                         currency: str | None = None,
                         labels: dict | None = None,
                         units: str | None = None) -> pd.DataFrame | dict[str, Any]:
        """
        Apply final harmonization steps (index augmentation, normalization, id walk)
        before returning a dataset to callers.

        ``currency`` (``'index'`` / ``'column'`` / ``None``) optionally attaches
        the ISO 4217 currency label to monetary tables; see
        :func:`lsms_library.currency.attach_currency`.  Applied last so it sits
        on the fully-finalized frame and is preserved by the downstream
        ``_relabel_j`` / ``_add_market_index`` steps in the caller.

        ``units`` is the price basis of a ``food_prices`` frame.  It is only
        recorded in that frame's Site Q reports.

        ``labels`` (GH #682) is the mapping-site label selection
        ``{target: variant}``, forwarded to
        :meth:`_apply_categorical_mappings`.  When not passed explicitly it is
        read from the ``_LABEL_SELECTION`` ContextVar, and ONLY when the stored
        request names this same ``method_name`` -- this method re-enters itself
        via ``_join_v_from_sample`` / ``_location_lookup``, and a selection
        asked of one table must not be applied to another table fetched
        underneath it.  See the module-level note above ``_LABEL_SELECTION``
        for why this one hop is out of band instead of a parameter.
        """
        if labels is None:
            requested = _LABEL_SELECTION.get()
            if requested is not None and requested[0] == method_name:
                labels = requested[1]

        if isinstance(df, dict):
            return df

        if isinstance(df, pd.DataFrame):
            # GH #1234: a missing `u` is U_UNKNOWN on EVERY route, cold or warm.
            # `map_index` renames it at `Wave.grab_data` and at the warm read
            # gates, but a `u` a wave script writes as a COLUMN (Malawi
            # crop_production) gets no `u` level until load_from_waves'
            # per-wave `_normalize_dataframe_index` promotes it, after
            # grab_data's map_index has run -- so the cold build served pd.NA
            # and the warm read 'Unknown'.  This asks `map_index` what it does
            # to each distinct `u` value and applies exactly that, with the
            # read gate's own `rename(level='u')`: map_index stays the ONE
            # definition, so the two sites cannot drift, and a NaN-policy NaN
            # it never matched is still not matched (GH #1118).  Before the
            # declared-index collapse below, whose groupby would drop the NA key.
            # Read path (`_finalize_result` is in _EXCLUDED_CALLABLES): 0 hashes.
            if 'u' in df.index.names:
                u_seen = df.index.get_level_values('u').unique().rename('u')
                u_served = map_index(pd.DataFrame(index=u_seen)).index
                u_renames = {old: new for old, new in zip(u_seen, u_served)
                             if pd.isna(old) != pd.isna(new)
                             or (not pd.isna(old) and old != new)}
                if u_renames:
                    attrs = dict(df.attrs)
                    df = df.rename(index=u_renames, level='u')
                    df.attrs = attrs

            df = self._augment_index_from_related_tables(df, scheme_entry, None)
            df = _normalize_dataframe_index(df, scheme_entry, None, method_name,
                                            country=self.name)

            # Re-key `i` through `updated_ids` BEFORE the v-join below.
            # `sample()` is finalised through this same method, so the `i` it
            # returns is already walked; joining a pre-walk `i` against it
            # matches only the households `updated_ids` never re-keyed.  For
            # Ethiopia ESS that is precisely the urban refreshment cohort, so
            # 2013-14 / 2015-16 came back 68.5% / 66.6% `v = NaN` and the
            # survivors were silently urban-only (GH #819).  Nothing else in
            # the pipeline reads `i` between here and the old position, and
            # `id_walk` is index-level-order agnostic, so this is a pure move.
            #
            # The flag is still set exactly once -- by `id_walk` itself, after
            # its per-wave concat -- and `_join_v_from_sample` carries it over
            # its merge with the explicit `result.attrs = dict(df.attrs)`,
            # which that merge needs because it *disagrees* on `attrs`
            # (tests/test_population.py::TestVJoinIsADisagreeingMerge).
            # The `reorder_levels` block stays after the v-join: it is the join
            # that adds the `v` level it has to place.
            #
            # GH #1245: a frame can reach here already walked with no flag --
            # every table DERIVED from a served one does (`food_quantities`
            # from the served `food_acquired`; Uganda's `nutrition` script
            # from the served `food_quantities`; measured on d353b7ea7, both
            # re-walked here).  The closure-resolved map made that harmless;
            # the single-pass rename is safe only because `id_walk` detects an
            # already-walked wave from its own ids and leaves it alone.  So
            # the flag is a fast path here, not the exactly-once guarantee.
            if (
                'i' in df.index.names
                and not df.attrs.get('id_converted')
                and method_name not in JSON_CACHE_METHODS
            ):
                # A trusted hit precedes the normal lazy map load. Make
                # can promote a country parquet with raw IDs (#2747).
                if (getattr(self, "assume_cache_fresh", False)
                        and not self._panel_ids_attempted):
                    self._load_optional_panel_ids()
                if self._updated_ids_cache is not None:
                    df = _parcel_operand.walk_country(
                        df, self.updated_ids, id_walk, country=self.name, table=method_name)

            # Join v from sample() for household-level tables that lack it.
            # Skip if v is already in the index OR already present as a
            # column (a legacy script may have written v alongside other
            # columns; joining again would create v_x/v_y name conflicts).
            current_names = list(df.index.names) if isinstance(df.index, pd.MultiIndex) else [df.index.name]
            v_already_present = ('v' in current_names
                                 or (isinstance(df, pd.DataFrame) and 'v' in df.columns))
            # Tables whose canonical index does NOT include v; joining v from
            # sample() would produce a non-canonical shape.  The set is declared
            # in lsms_library/data_info.yml ("Join v from sample" + index_info),
            # NOT hardcoded here (GH #436), so adding such a feature needs no
            # framework-code edit.  See _no_v_join_tables() below.
            if (not v_already_present
                    and 'i' in current_names
                    and 't' in current_names
                    and method_name not in _no_v_join_tables()
                    and 'sample' in self.data_scheme):
                df = self._join_v_from_sample(df)

            if isinstance(df.index, pd.MultiIndex):
                index_names = list(df.index.names)
                preferred = ['i', 't', 'v', 'm']
                desired_order = [name for name in preferred if name in index_names]
                desired_order += [name for name in index_names if name not in desired_order]
                if desired_order != index_names:
                    try:
                        df = df.reorder_levels(desired_order)
                    except ValueError as exc:
                        warnings.warn(
                            f"Could not reorder index levels for {method_name}: {exc}"
                        )

            # Normalise "Relation" -> "Relationship" so kinship expansion fires
            if "Relation" in df.columns and "Relationship" not in df.columns:
                df = df.rename(columns={"Relation": "Relationship"})

            # Auto-apply categorical mappings where table name matches
            # a column or index name (issue #49).  For derived food tables,
            # protect the reserved 'kg'/'Value' u-sentinels from a country's
            # #+name: u remap (GH #361).
            # IU has already replaced every native u with a standard unit.
            # Keep both kg and L out of the native-label dictionary without
            # reserving L on the native or legacy kilogram paths.
            iu = method_name == 'food_quantities' and 'iu_coverage' in df.attrs
            if iu:
                df = df.rename_axis(index={'u': '_iu'})
            protect = method_name in _U_SENTINEL_PROTECTED_METHODS
            # A missing label (marker or null) keeps its Preferred Label
            # (maintainer ruling 2026-12-23).  The mapper mutates its input.
            preferred = (self._apply_categorical_mappings(
                df.copy(), protect_u_sentinels=protect)
                if labels and any(isinstance(v, str)
                                  and v.removesuffix(' Label') != 'Preferred'
                                  for v in labels.values()) else None)
            df = self._apply_categorical_mappings(
                df,
                protect_u_sentinels=protect,
                labels=labels,
            )
            if preferred is not None:
                df = _keep_preferred_where_label_missing(df, preferred, labels)
            if iu:
                df = df.rename_axis(index={'_iu': 'u'})

            # Expand Relationship -> Generation, Distance, Affinity
            if "Relationship" in df.columns:
                roster_country = self.name if method_name == "household_roster" else None
                df = _expand_kinship(df, roster_country=roster_country)

            # Apply ``harmonize_<method_name>`` mapping to the ``j`` index
            # level when such a categorical_mapping table exists (GH #180,
            # #168).  Runs after :meth:`_apply_categorical_mappings` because
            # the table name (``harmonize_assets``, ``harmonize_food``, …)
            # does not match the index level name (``j``) so the auto-dispatch
            # above cannot fire.  Generalises the original assets-only hook
            # so future ``harmonize_education``, ``harmonize_housing``, etc.
            # tables auto-apply by convention.
            asset_item_codes = None
            if (method_name
                    and isinstance(df.index, pd.MultiIndex)
                    and 'j' in df.index.names):
                ha_table = self.categorical_mapping.get(f'harmonize_{method_name}')
                if ha_table is not None and 'Preferred Label' in ha_table.columns:
                    source = _categorical_key_column(ha_table)
                    if source is not None:
                        rdict = ha_table.set_index(source)['Preferred Label'].to_dict()
                        observe_assets = (method_name == 'assets'
                                          and self.name in _ASSET_LABEL_COLLISION_COUNTRIES
                                          and rdict and df.index.names.count('j') == 1)
                        if observe_assets:
                            j_pos = df.index.names.index('j')
                            before = df.index.codes[j_pos]
                        df = df.rename(index=rdict, level='j')
                        if observe_assets:
                            asset_item_codes = (before, df.index.codes[j_pos])

            # Normalise variant spellings to canonical forms
            if method_name:
                df = _enforce_canonical_spellings(df, method_name)

            # Enforce rejected column-name spellings (e.g. Effected→Affected)
            df = _enforce_rejected_column_spellings(df)

            # Enforce declared dtypes from data_scheme.yml
            if isinstance(scheme_entry, dict):
                _enforce_declared_dtypes(df, scheme_entry, country=self.name,
                                         table=method_name)

            # Enforce canonical dtypes from data_info.yml (wins over country-level
            # declarations; e.g. household_roster Age is Float64 per the canonical
            # schema, and a country's ``Age: int`` no longer rounds it first, GH #2057)
            if method_name:
                _enforce_canonical_dtypes(df, method_name, country=self.name)
                df = _cast_declared_int_levels(df, method_name)

            # Defensive: drop any row where every non-index column is NaN.
            # Wave-level scripts can leak hollow rows (e.g. survey questionnaire
            # entries where every food/quantity/expenditure field is missing
            # but a unit code happened to be filled in); plain dropna(how='all')
            # only fires when literally every column is NaN, which is rarely
            # the case once unit/cfactor columns enter the picture.  Wave
            # scripts that need the stricter "drop unless any DATA column is
            # non-null" form should use ``subset=`` themselves; this step is
            # the universal safety-net.
            #
            # GH #645: say how many rows it took.  This step is where a *value*
            # corruption upstream turns into a silent *deletion* -- a nulled
            # `Educational Attainment` is a deleted person, because the table
            # has exactly one column.  30% of Guatemala's individual_education
            # vanished here and nothing said a word (the cell was still graded
            # `sane`).  INFO, not a warning: legitimately-hollow rows are
            # common and this must not cry wolf on every table.  Whether it
            # should escalate above some rate is a judgement for the
            # maintainer, deliberately not made here.
            n_before = len(df)
            unfiltered = df if asset_item_codes is not None else None
            # GH #2075: capture per-wave wholly unanswered FIES rows right
            # before dropna(how='all') removes them; read path, 0 cache hashes.
            _fies_unanswered = None
            if method_name == 'food_security' and isinstance(df, pd.DataFrame):
                from ._fies_coverage_audit import count_unanswered_by_wave as _count_fies_unanswered
                _fies_unanswered = _count_fies_unanswered(df)
            df = df.dropna(how='all')
            if len(df) < n_before and n_before:
                if unfiltered is not None:
                    # dropna preserves order but the relabeled index is not a
                    # safe join key. Apply its row mask to the snapshots.
                    kept = unfiltered.notna().any(axis=1).to_numpy()
                    asset_item_codes = tuple(codes[kept] for codes in asset_item_codes)
                n_dropped = n_before - len(df)
                logger.info(
                    "%s/%s: dropna(how='all') removed %d of %d rows (%.1f%%) "
                    "-- every dropped row had NO non-index data at all",
                    self.name, method_name or "?", n_dropped, n_before,
                    100.0 * n_dropped / n_before)
            del unfiltered

            # GH #1562: coping strategies.  Fillers and missing codes are served
            # NA in their HowCoped<n> position, and HowCopedSet is the build's
            # set where it wrote one, else the positions, with the filler and
            # "did nothing" rules applied to both (lsms_library/coping.py,
            # labels per country in _/coping.yml).  AFTER the dropna above so
            # the rules never delete a recorded shock; read path, so 0 hashes
            # (this method and coping.* are in _EXCLUDED_CALLABLES).
            if method_name == 'shocks':
                df = normalise_coping(df, self.name)

            # GH #1943 (ruling @ligon, 2026-12-10): an exact (0, 0) coordinate
            # pair is MISSING, in every country -- both coordinates are served
            # NA; a lone zero is kept (the prime meridian crosses Ghana, the
            # equator Uganda).  Every table carrying Latitude AND Longitude.
            # Disclosed, not warned: counted per wave in
            # attrs['coordinates_withheld'] and `coordinates.zero_pair_reports`.
            # AFTER the dropna above, so blanking a pair never deletes a row,
            # and before the audits below, so they see the served values.  Read
            # path (this method and coordinates.* are in _EXCLUDED_CALLABLES),
            # so the parquet keeps the released pair and no hash moves.
            df = withhold_zero_pairs(df, country=self.name, table=method_name)

            # Issue 2471: a REQUIRED column these rounds do not provide is served
            # empty.  After the `dropna` and the coping rules above, which must see
            # only what was provided; before SITE B below, which reports it.
            df = Country._serve_absent_required(self, df, scheme_entry, method_name)

            # Post-condition: the `s` (acquisition source) axis is canonical.
            # Runs here -- after mappings/spellings/dropna -- so it validates the
            # frame the caller actually receives, and so a country's
            # categorical_mapping or `spellings` entry cannot smuggle a
            # non-canonical source past it.  No-op for the tables without an `s`
            # level, i.e. everything but food_acquired + _FOOD_DERIVED.
            #
            # This guard passes on all current data (GH #537); it exists to make
            # a future regression loud rather than silently wrong, because `s` is
            # a bare string literal in 19 of the 20 build scripts that set it.
            validate_acquisition_source(df)

            # Rescale sampling weights to within-wave mean 1.  Read-path only:
            # the parquet keeps the raw (expansion or already-normalised)
            # values.  Runs after `_enforce_canonical_dtypes` -- so no dtype
            # coercion follows the division -- and after the `dropna(how='all')`
            # above, so the divisor is the mean over exactly the rows the caller
            # receives.  Scoped to `sample`: no other table's `weight` column,
            # should one ever exist, is touched.  See
            # `_normalise_sample_weights` for the rule and its cost.
            if method_name == 'sample':
                df = _normalise_sample_weights(df, country=self.name)

            # Attach the ISO 4217 currency label (last, so it rides through the
            # caller's _relabel_j / _add_market_index without being dropped).
            if currency is not None and method_name and not df.empty:
                df = attach_currency(df, self.name, method_name, mode=currency)

            # Record the country so a later standalone convert() can recover it
            # (Feature output instead carries `country` in the index).
            df.attrs['country'] = self.name
            _parcel_operand.project_country(df, country=self.name, table=method_name)

            # GH #931: the country's DECLARED unit masses, for the crop kg
            # ladder (`transformations.harvest_kg_factors`), which is an
            # analyst-called transform with no Country to ask.  Keyed by
            # country so `Feature` can carry it per country
            # (`feature._ATTRS_CARRIERS`).  A config read, and here for the
            # population record's two reasons: this re-runs on every read, and
            # `_finalize_result` is in `_build_registry._EXCLUDED_CALLABLES`, so
            # it costs no cache invalidation.  Metadata only.
            if method_name in {'crop_production', 'plot_inputs'}:
                try:
                    df.attrs[UNIT_KG_ATTRS_KEY] = {self.name: self._unit_kg_factors()}
                except Exception as exc:
                    warnings.warn(
                        f"{self.name}: could not attach the declared unit "
                        f"masses (attrs[{UNIT_KG_ATTRS_KEY!r}]; "
                        f"{type(exc).__name__}: {exc}).  The table is "
                        f"unaffected, but crop/input transforms will apply no u_kg "
                        f"declaration to it.")

            # Attach what this survey's documentation says the sample
            # REPRESENTS, per wave (GH #603/#601).  Metadata only: it adds
            # `attrs`, never a row, a column or a value.  Here rather than at
            # cache-write time for the same two reasons as SITE B below --
            # `_finalize_result` re-runs on every read (warm cache included),
            # and it is in `_build_registry._EXCLUDED_CALLABLES`, so attaching
            # here costs no cache invalidation.  MEASURED, not assumed.
            attach_population(df, self.name)

            # Attach how each wave's sample was DRAWN (GH #793) -- the sibling
            # of the population record above, with the same placement for the
            # same two reasons: `_finalize_result` re-runs on every read (warm
            # cache included), and it is in `_build_registry._EXCLUDED_CALLABLES`,
            # so attaching here costs no cache invalidation.  Metadata only.
            # `known_waves`: most curated countries leave their first wave
            # uncurated, and a one-wave frame of it must resolve `exact` (an
            # `unrecorded` placeholder), not fall back to every other wave's
            # record (red team r1, GH #793).  Read only for a curated country,
            # the same gate as the cluster-identity check below: an uncurated
            # one pays one lru_cache lookup, and never touches `self.waves`.
            attach_sampling(
                df, self.name,
                known_waves=self.waves if sampling_records(self.name) else None)

            # Attach what reference period the food numbers COVER, per wave
            # (GH #851).  Same placement and the same two reasons as the
            # population record above: `_finalize_result` re-runs on every read,
            # and it is in `_build_registry._EXCLUDED_CALLABLES`, so this costs
            # no cache invalidation.  Metadata only -- it adds `attrs`, never a
            # row, a column or a value.
            #
            # A config read, deliberately NOT a join against `interview_date`:
            # that table is itself finalized (so the join re-enters this
            # function unboundedly), and four food countries -- Guatemala,
            # Panama, GhanaSPS, EthiopiaRHS -- do not have it at all, which
            # would turn a metadata annotation into an AttributeError on a data
            # call.  Both measured before this landed.
            attach_recall(df, self.name, method_name)

            # GH #2211: farm_participation's per-wave Response counts, the Yes/No
            # disagreements between instruments or visits (ruling 6) and the
            # reviewed spine counts (ruling 2), in attrs['farm_participation'].
            # Same placement and reasons as the records above: counts only, no
            # row or value changes, and read path (this method and the
            # farm_participation read functions are in _EXCLUDED_CALLABLES).
            if method_name == 'farm_participation':
                _farm_participation_attrs(df, self.name, self.file_path)

            # Attach the DERIVATIONS summary -- which served rows are
            # constructions rather than survey answers, per registry key
            # (SkunkWorks/derived_values.org).  Counted from the frame's own
            # `Derivation` column, so a wave slice reports what it carries.
            # Same placement and the same two reasons as the two records
            # above: `_finalize_result` re-runs on every read, and it is in
            # `_build_registry._EXCLUDED_CALLABLES`, so this costs no cache
            # invalidation.  Metadata only -- it adds `attrs`, never a row, a
            # column or a value.  The row label itself is written by the wave
            # script that made the derivation, never here.
            _attach_table_derivations(df, self.name, method_name)
            # GH #2182: a table built from other cached tables (`Cache
            # Dependencies`) also names its inputs' keys, merged after its
            # own summary and never over it.
            _point_at_upstream_derivations(self, df, method_name)

            # GH #2264: which uses each wave of crop_disposition asks and
            # ships (countries/{C}/_/crop_disposition_uses.yml).  Same
            # placement and the same two reasons as the records above.
            if method_name == 'crop_disposition':
                from .crop_disposition_uses import attach as _attach_crop_uses
                _attach_crop_uses(df, self.name)

            # GH #1487: the four audits below describe the waves being served.
            audit_scope = _READ_AUDIT_WAVES.get()
            # GH #1983: the cells decoded as missing-value codes in the source
            # files read for this table, by tier and meaning, for the waves
            # requested.  Metadata only, like the records above.
            # A derived food table reports the reads of the food_acquired it
            # is built from (the roster-derived table copies the roster's).
            _codes_table = 'food_acquired' if method_name in Country._FOOD_DERIVED else method_name
            if (isinstance(df, pd.DataFrame)
                    and _missing_codes.has_reports(self.name, _codes_table)):
                _waves = set(map(str, getattr(self, 'waves', None) or ()))
                if audit_scope is not None and audit_scope[0] == method_name:
                    _served = audit_scope[1]
                else:
                    # Filter by the frame's `t` only where `t` labels are wave
                    # labels (not Nigeria's rounds); an empty frame filters all.
                    _t = (set(map(str, df.index.unique('t'))) if 't' in (df.index.names or ())
                          else None)
                    _served = _t if _t is not None and _t <= _waves else None
                _codes = _missing_codes.summary(self.name, _codes_table, waves=_served,
                                                all_waves=_missing_codes.wave_folders(self))
                if _codes:
                    df.attrs[_missing_codes.ATTRS_KEY] = _codes
            audited = (self._restrict_to_waves(df, audit_scope[1])
                       if audit_scope is not None and audit_scope[0] == method_name
                       else df)

            # GH #2075: attach read-time FIES answered-item coverage counts on
            # `df.attrs['fies_coverage']` (metadata only; `_finalize_result` is
            # in `_EXCLUDED_CALLABLES`, so 0 cache hashes move).
            if method_name == 'food_security' and isinstance(df, pd.DataFrame):
                from ._fies_coverage_audit import attach_fies_coverage as _attach_fies_coverage
                _fies_waves = (
                    audit_scope[1]
                    if audit_scope is not None and audit_scope[0] == method_name
                    else None
                )
                _attach_fies_coverage(
                    df, audited, country=self.name,
                    unanswered_by_wave=_fies_unanswered, waves=_fies_waves,
                )

            # SITE B of the null-content audit.  Every other guard on this
            # table checks that a required declared column is PRESENT; this one
            # checks it holds something.  Niger 2014-15's `Latitude` is present,
            # `float`, and 0-of-270 populated, and passes all of them.
            #
            # Here rather than beside `_assert_built_required_columns` for two
            # reasons, both load-bearing:
            #   (1) `_finalize_result` runs on EVERY read, warm cache included,
            #       so unlike GH #323's collapse audit this signal does not have
            #       to be stamped into the parquet and replayed -- it simply
            #       re-runs.  (#323 could not do that: its evidence is destroyed
            #       before the parquet is written.  Ours is IN the parquet.)
            #   (2) `_finalize_result` is in `_build_registry._EXCLUDED_CALLABLES`
            #       as read-path code, so adding this costs no cache
            #       invalidation.  MEASURED, not assumed.
            check_declared_columns(
                audited, _required_scheme_columns(scheme_entry),
                country=self.name, table=str(method_name or "?"))

            # SITE Q of the content audit (GH #857).  Site B asks whether a
            # declared column holds ANYTHING; this asks whether what it holds
            # is POSSIBLE.  Tanzania 2020-21 reports 7,500,000 kg of coconuts
            # from one plot: present, non-null, correctly typed, uniquely
            # indexed, and graded `sane`.  It COUNTS AND NAMES the rows and
            # changes not one value -- see lsms_library/quantity_audit.py for
            # the rule and for why clipping is the wrong repair.
            #
            # Here for the same two reasons as SITE B: `_finalize_result` runs
            # on EVERY read, warm cache included, so the finding needs no
            # stamp-and-replay (unlike GH #323, the evidence is IN the
            # parquet); and it is in `_build_registry._EXCLUDED_CALLABLES`, so
            # this costs no cache invalidation.  MEASURED, not assumed: 0 of 12
            # probed table hashes and 0 of 5 build fingerprints moved.
            check_quantities(
                audited, country=self.name, table=str(method_name or "?"),
                units=units)

            # SITE I (GH #847): a NaN on a DECLARED INDEX LEVEL.  Site B asks
            # whether a declared column holds anything; this asks the same of
            # the declared levels themselves.  The row is SERVED, so no
            # build-path guard fires; it vanishes in the first groupby
            # (`groupby` defaults to dropna=True), counted at the collapse by
            # GH #323 and otherwise never counted.  Warns-and-names, same
            # ledger pattern as the other two guards; the country-level fix
            # (sentinel / explicit drop) is deliberately not a framework
            # function.
            #
            # Here for the same two reasons as SITE B: `_finalize_result` runs
            # on EVERY read (warm cache included), so no stamp-and-replay is
            # needed; and it is in `_build_registry._EXCLUDED_CALLABLES`, so
            # this costs no cache invalidation.  Measured (stash-probe,
            # 2026-09-13): 0 of 10 probed table hashes and 0 of 3 build
            # fingerprints moved.
            #
            # The level list is the union of the country's OWN declaration
            # (`data_scheme.yml`, under whatever spelling it uses) and the
            # canonical one (`data_info.yml`'s Index Info, plus the table's
            # `level_aliases` spellings -- e.g. Niger declares no `v` but the
            # v-join adds one, and Uganda spells the plot axis `plot` where
            # the canonical name is `plot_id`).  A frame whose index matches
            # either list still names the NaN-keyed level; both lists are
            # cheap to build and the audit only ever inspects levels the
            # frame actually carries.
            _index_levels = list(_declared_index_levels(scheme_entry))
            _canonical = _canonical_index_levels().get(str(method_name or ""), ())
            _aliases = _canonical_index_level_aliases().get(str(method_name or ""), {})
            for lvl in _canonical:
                if lvl not in _index_levels:
                    _index_levels.append(lvl)
                alias_of = {a for a, c in _aliases.items() if c == lvl}
                for a in alias_of:
                    if a not in _index_levels:
                        _index_levels.append(a)
            check_index_levels(
                audited, _index_levels,
                country=self.name, table=str(method_name or "?"))

            # Is `v` the same cluster across the waves in this frame (GH #942)?
            # Declared per wave BOUNDARY in `sampling.yml`'s `panel:` block;
            # warns (never rewrites) when the frame crosses one declared
            # `wave-scoped` / `redefined` / `mixed`.  At `Country`, not
            # `Feature`, because the hazard is pooling WAVES of one country.
            # Here for the reasons SITE B gives: runs on every read, and
            # `_finalize_result` is in `_EXCLUDED_CALLABLES`, so it moves no
            # cache hash.  Reports once per outermost table call; see
            # `sampling.outermost_call`.
            if sampling_records(self.name):
                check_cluster_identity(
                    audited, country=self.name, table=str(method_name or "?"),
                    waves=self.waves)

            if asset_item_codes is not None and isinstance(df.index, pd.MultiIndex):
                groups, rows = _asset_label_collision_counts(df.index, *asset_item_codes)
                if groups:
                    warnings.warn(
                        f"Preferred asset labels create duplicate index keys from distinct "
                        f"item keys ({groups} groups, {rows} affected rows). "
                        "The relabel does not collapse or remove rows.",
                        AssetLabelCollisionWarning, stacklevel=2)

        return df

    def _serve_absent_required(self, df: pd.DataFrame, scheme_entry: Any,
                               method_name: str) -> pd.DataFrame:
        """Add, empty and typed, the REQUIRED columns the rounds in *df* lack.

        A round built from ``data_info.yml`` needs no declaration; one built by
        a script needs an entry in ``_/absent_columns.yml``, and without it the
        column stays missing, so ``_assert_built_required_columns`` raises.  See
        :mod:`lsms_library.absent_columns`.  Read path only: the parquet keeps
        what was built, and optional columns keep the #1742 rule.
        """
        required = _required_scheme_columns(scheme_entry)
        if not required or not len(df) or 't' not in df.index.names:
            return df
        listed = absent_columns(self.name, method_name)
        absent = [c for c in required if c not in df.columns and c not in df.index.names]
        if method_name == 'assets' and _AGGREGATE_ASSETS.get() is self and 'Value' in absent:
            # Leave this structural error to _aggregate_asset_labels. A
            # synthesized column would make a broken result look valid.
            absent.remove('Value')
        if not absent and not listed:
            return df
        if listed:
            check_against_scheme(listed, country=self.name, table=method_name,
                                 waves=self.waves, required=required)
            report_arrivals(df, listed, country=self.name, table=method_name)
        rounds = set(map(str, df.index.get_level_values('t').dropna().unique()))
        if not rounds:
            return df
        everywhere = listed_for(listed, rounds)
        # When a producer omits a field, a pooled cache can still carry
        # it from another round. Put it last on both read paths.
        moved = [c for c in required if c in everywhere and c in df.columns
                 and not df[c].notna().any()]
        # Both Niger ECVMA producers explicitly emit a typed placeholder
        # between SoilType and Irrigated (#2187). Keep that position on
        # a slice of the pooled table as well (#1944). A physically absent
        # field still goes through the regular insertion path below.
        if (self.name == 'Niger' and method_name == 'plot_features'
                and rounds <= {'2011-12', '2014-15'} and 'SoilFertility' in moved):
            evidence = site_b_absent_columns(self.name, method_name)
            if all(evidence.get(w, {}).get('SoilFertility', {}).get('status') == 'not-asked'
                   for w in rounds):
                moved.remove('SoilFertility')
        if absent and not set(absent) <= everywhere:
            backend = scheme_entry.get('materialize')
            backend = backend.lower() if isinstance(backend, str) else None
            known = set(map(str, self.waves))
            scripted = [w for w in (rounds if set(rounds) <= known else self.waves)
                        if self._is_script_path(method_name, backend, [w])]
            unlisted = [c for c in absent
                        if any(c not in listed.get(str(w), ()) for w in scripted)]
            if unlisted and getattr(self, 'assume_cache_fresh', False):
                # A cold build can publish its pre-finalize parquet before
                # failing the script check. Trusting the fingerprint on the
                # next read must not turn that failure into a successful read.
                self._assert_built_required_columns(
                    df, method_name, {c: scheme_entry[c] for c in unlisted},
                    is_script_path=True)
            absent = [c for c in absent if c not in unlisted]
        added = [c for c in required if c in moved or c in absent]
        if not added:
            return df
        # GH #1218 already handles extended declarations and microsecond
        # dates. Use only the dtypes, never its zero-row coverage marker.
        empty = _empty_declared_frame({c: scheme_entry[c] for c in added})
        _enforce_canonical_dtypes(empty, method_name, country=self.name)
        result = df.drop(columns=moved)
        for col in added:
            result[col] = pd.Series(index=df.index, dtype=empty[col].dtype)
        return result

    @cached_property
    def _country_cache_dependencies(self) -> dict[str, tuple[str, ...]]:
        """Opt-in L2-country build dependencies, independent of output columns."""
        resources = self.resources
        if not isinstance(resources, dict) or "Cache Dependencies" not in resources:
            return {}
        declared = resources["Cache Dependencies"]
        scheme = resources.get("Data Scheme")
        tables = (set(scheme) - JSON_CACHE_METHODS if isinstance(scheme, dict) else set())
        tables -= set(self._ROSTER_DERIVED) | set(self._FOOD_DERIVED)
        label = f"{self.name}/Cache Dependencies"
        if not isinstance(declared, dict):
            raise ValueError(f"{label}: expected a mapping of table names to lists")
        graph = {}
        for owner, dependencies in declared.items():
            if not isinstance(owner, str) or owner not in tables:
                raise ValueError(f"{label}: unknown cached table {owner!r}")
            if (not isinstance(dependencies, list) or not dependencies
                    or any(not isinstance(dep, str) or dep not in tables for dep in dependencies)):
                raise ValueError(f"{label}: {owner!r} needs a nonempty list of cached table names")
            if len(set(dependencies)) != len(dependencies):
                raise ValueError(f"{label}: duplicate dependency for {owner!r}")
            graph[owner] = tuple(sorted(dependencies))

        visiting, checked = set(), set()

        def visit(name):
            if name in visiting:
                raise ValueError(f"{label}: cycle involving {name!r}")
            if name in checked:
                return
            visiting.add(name)
            for dep in graph.get(name, ()):
                visit(dep)
            visiting.remove(name)
            checked.add(name)

        for owner in graph:
            visit(owner)
        return graph

    def _table_cache_hash(self, method_name: str, waves: list[str]) -> str | None:
        """Fingerprint declared country inputs as well as the table's own build."""
        graph = self._country_cache_dependencies
        if method_name not in graph:
            return self._own_table_cache_hash(method_name, waves)
        memo = {}

        def digest(name, selected_waves):
            if name not in memo:
                own = self._own_table_cache_hash(name, selected_waves)
                if own is None:
                    raise ValueError(f"{self.name}/{method_name}: no cache fingerprint for {name!r}")
                inputs = [(dep, digest(dep, self.waves)) for dep in graph.get(name, ())]
                memo[name] = (hashlib.sha256(json.dumps(
                    ["country-cache-dependencies-v1", own, inputs]).encode()).hexdigest()
                    if inputs else own)
            return memo[name]

        return digest(method_name, waves)

    def _own_table_cache_hash(self, method_name: str, waves: list[str]) -> str | None:
        """Composite content hash for the L2-country parquet of
        *method_name* across *waves* (v0.8.0 cache invalidation).

        Composed from each wave's :meth:`Wave._input_hash`, so editing a
        single wave's source / config / script busts the country hash and
        triggers a rebuild that re-reads only the changed wave's L2-wave
        parquet.  Returns ``None`` (``unverifiable`` -> read-if-present)
        when no wave can produce an input hash, so tables the scheme
        can't introspect never regress the v0.7.0 fast path.

        **The hash is wave-set-INDEPENDENT (GH #891).**  It folds
        ``set(waves) | set(self.waves)``, not the requested set, because
        every request for this table -- all waves or one -- shares the single
        cache path ``var/{table}.parquet``.  Folding the *requested* set made
        ``sample(waves=['2016-17'])`` and ``sample()`` grade each other's cache
        stale and rebuild it on every alternation, which is what #891 reports.

        Taking the union rather than simply ``self.waves`` keeps an exotic
        caller (a wave not in ``self.waves``) covered instead of silently
        unhashed.  For every ordinary call the union equals ``self.waves``, so
        an all-waves request hashes **byte-identically to the pre-#891
        payload** and no warm all-wave parquet is invalidated by this change.

        Coverage is no longer carried by the hash, so it has to be carried
        somewhere: the parquet records the waves it was built from under
        ``lsms_cache_waves`` (see :func:`local_tools.read_parquet_cache_waves`)
        and the read path serves it only to a request it actually covers.
        Dropping the wave set from the hash *without* that manifest would serve
        a one-wave parquet to an all-wave request -- see GH #892 for the same
        failure in the ``assume_cache_fresh`` branch.
        """
        try:
            wave_hashes: list[str] = []
            any_hash = False
            for w in sorted(set(waves) | set(self.waves)):
                try:
                    wh = self[w]._input_hash(method_name)
                except (KeyError, AttributeError, OSError):
                    wh = None
                wave_hashes.append(f"{w}={wh or 'none'}")
                if wh is not None:
                    any_hash = True
            # Country-level inputs that wave hashes miss: the country-level
            # concatenator script ``{country}/_/{table}.py`` (e.g.
            # Uganda/_/food_acquired.py), the country module
            # ``{country}/_/{name.lower()}.py`` (e.g. uganda.py, whose
            # helpers the wave scripts import), and the country mapping.
            # Without these, editing the concatenator or the country
            # module leaves the hash unchanged and serves stale data --
            # exactly the food_acquired_to_canonical class of bug.
            country_dir = self.file_path
            cdir = country_dir / "_"
            country_script = cdir / f"{method_name}.py"
            script_hash = cached_file_hash(country_script)
            country_parts = [
                "ctbl=" + (script_hash or "none"),
                "cmod=" + (cached_file_hash(cdir / f"{self.name.lower()}.py") or "none"),
                "cmap=" + (cached_file_hash(cdir / "mapping.py") or "none"),
                # data_scheme.yml declares the table registry and the
                # `materialize: make` flags (which decide YAML-path vs
                # script-path builds) -- build-relevant config, so an edit
                # must invalidate.  Since #436/#455 it also carries
                # per-feature `join_v` / derived declarations; those are
                # read-time transforms, so hashing the whole file
                # over-invalidates harmlessly on such edits (same coarse
                # whole-file approach as data_info.yml).
                "cscheme=" + (cached_file_hash(cdir / "data_scheme.yml") or "none"),
                # The Makefile defines how every script-path (`!make`) table
                # in this country is built, so an edit to it must invalidate.
                # Country-level (one per country); affects all the country's
                # tables (YAML-path included -- a harmless over-invalidation,
                # since the Makefile is edited rarely).
                "cmake=" + (cached_file_hash(cdir / "Makefile") or "none"),
            ]
            # Isolated Make builders can use membership and renames,
            # even when they aggregate away the household index (#2748).
            # Wave keys separately track what their own producers use.
            if method_name not in JSON_CACHE_METHODS and "panel_ids" in self.data_scheme:
                country_parts.extend(self._panel_json_hash_parts())
            # The prepared-Wave collectors choose which physical evidence
            # becomes the Country footer. A later warm read can validate the
            # report fields, but cannot reconstruct that original path.
            # Fingerprint the exact collector for its owner even when the
            # current caller uses a different backend or wave subset.
            if (self.name, method_name) == ("Nigeria", "interview_date"):
                country_parts.append("prepared-date-receipts=" +
                                     explicit_build_dependency_fingerprint(
                                         _nigeria_prepared_date_reports))
                # GH #2037: the W5 shape owner decides which columns the
                # strict Make route serves; hashed here, not in every table.
                country_parts.append("w5-date-shape-owner=" +
                                     explicit_build_dependency_fingerprint(
                                         _nigeria_w5_date_shape_owner))
            elif method_name == "crop_production" and self.name in {"Tanzania", "Niger"}:
                collector = (_tanzania_prepared_crop_month_reports if self.name == "Tanzania"
                             else _niger_prepared_crop_month_reports)
                country_parts.append("prepared-date-receipts=" + ":".join(
                    explicit_build_dependency_fingerprint(root)
                    for root in (collector, _prepared_crop_month_reports)))
            elif (self.name, method_name) == ("Ethiopia", "crop_production"):
                country_parts.append("prepared-date-receipts=" + ":".join(
                    explicit_build_dependency_fingerprint(root)
                    for root in (_ethiopia_prepared_crop_month_reports,
                                 _ethiopia_crop_month_make_stamp)))
            if method_name == "crop_production" and self.name in {"Ethiopia", "Malawi", "Mali", "Niger"}:
                # A normalized Country report cannot recover its original
                # Wave identity. Retire earlier evidence on these keys only.
                country_parts.append("ordinary-month-owner=" + ":".join(
                    explicit_build_dependency_fingerprint(root)
                    for root in (_owned_crop_month_wave_dates, _require_crop_month_reports)))
            # Wave._input_hash does not see country-script source literals
            # (GH #1288). Keep the Make closure separate: it also hashes
            # Other tables, which can themselves call this method.
            if script_hash is not None and method_name not in JSON_CACHE_METHODS:
                country_parts += _country_script_dvc_hash_parts(
                    country_dir, country_script)
            # Content-hash EVERY country-level build INPUT (not just ctbl/cmod/cmap):
            # .py helper bodies (e.g. _age_helpers.py) AND .csv/.json/.txt data
            # tables -- so a LOCAL helper or conversion table is versioned
            # (GH #522, rounds 7-8).
            for p in sorted(cdir.glob("*")):
                if p.suffix.lower() in _BUILD_INPUT_SUFFIXES:
                    country_parts.append(f"cbinp:{p.name}=" + (cached_file_hash(p) or "none"))
            # Country-level build-time .org inputs (food_items.org,
            # categorical_mapping.org, unit_labels.org, ...), CONTENTS.org
            # excluded.  These are read by the country-level concatenator /
            # harmonization helpers at build time.
            for org in sorted(cdir.glob("*.org")):
                if org.name in _ORG_HASH_SKIP:
                    continue
                country_parts.append(f"corg:{org.name}=" + (cached_file_hash(org) or "none"))
            country_parts += _categorical_dir_hash_parts("corg", cdir)  # GH #953
            country_parts += _no_kg_factor_hash_parts(cdir)  # GH #2089
            if any(not p.endswith("=none") for p in country_parts):
                any_hash = True
            if not any_hash:
                return None
            # Build-path framework transform CODE (GH #522 / cache step 2):
            # folded in AFTER the any_hash gate so it never makes an otherwise
            # unintrospectable table falsely "verifiable"; degrades to "none".
            try:
                btf = build_transforms_fingerprint(method_name)
            except Exception:
                btf = "none"
            # Country-level build modules run framework helpers via dynamic
            # dispatch (concatenator scripts, df_edit hooks in the country
            # module).  Fold the lsms_library-import closures of every build
            # module in the country _/ dir (GH #522, both routes).  Per-wave
            # script tables also get this via each wave's _input_hash.
            try:
                country_pys = tuple(sorted(str(p) for p in cdir.glob("*.py"))) if cdir.is_dir() else ()
                fwimp = framework_imports_fingerprint(country_pys)
            except Exception as exc:
                # Normally retain the partial hash. If the caller promotes
                # this warning to an error, the existing outer catch returns
                # None, as it does for other country-hash failures.
                warnings.warn(
                    f"Framework import fingerprint unavailable for {self.file_path} "
                    f"table {method_name!r}; cache invalidation is degraded: "
                    f"{type(exc).__name__}: {exc}",
                    RuntimeWarning, stacklevel=2,
                )
                fwimp = ""
            payload = (f"schema={LSMS_CACHE_SCHEMA}\x1ftable={method_name}\x1f"
                       + f"btf={btf}\x1f"
                       + (f"fwimp={fwimp}\x1f" if fwimp else "")
                       + "\x1f".join(country_parts) + "\x1f"
                       + "\x1f".join(wave_hashes))
            return hashlib.sha256(payload.encode()).hexdigest()
        except Exception:
            return None

    def _cache_covers_waves(self, cache_path, waves: list[str], freshness: str) -> list[str] | None:
        """Wave coverage of the L2-country parquet at *cache_path*, or ``None``
        when it cannot be established (GH #891).

        A cached parquet may be served to a request only when it was built from
        a superset of the requested waves.  Coverage comes from the
        ``lsms_cache_waves`` manifest; the frame's own ``t`` values are NOT a
        substitute, because a wave that contributed zero rows is dropped during
        aggregation and would then be permanently unsatisfiable.

        Migration (parquets written before #891 carry no manifest):

        - *freshness* ``fresh`` -- the stored hash equals the current
          wave-independent expectation.  Under the pre-#891 scheme that hash was
          computed from the REQUESTED waves, so a parquet whose stored hash
          matches the all-waves expectation can only have been stamped by an
          all-waves request.  Coverage is therefore ``self.waves``.  (A parquet
          built from a subset was stamped with that subset's hash, which cannot
          equal the all-waves expectation, so it grades ``stale`` and rebuilds.)
        - ``legacy`` / ``unverifiable`` -- no hash at all, or none computable, so
          nothing corroborates coverage.  Return ``None``: the caller serves it
          only to a full-``self.waves`` request and otherwise rebuilds once,
          which writes a manifest and ends the ambiguity for that cell.
        """
        stamped = read_parquet_cache_waves(cache_path)
        if stamped is not None:
            return stamped
        if freshness == "fresh":
            return list(self.waves)
        return None

    def _union_waves(self, *wave_lists) -> list[str]:
        """Union of *wave_lists*, ordered by ``self.waves`` (GH #891).

        Cross-wave concat order follows the country's declared wave order, so
        the union is emitted in that order rather than in request or set order;
        any wave not declared by the country (an exotic explicit request) is
        appended, sorted, so the result is deterministic.
        """
        seen: set[str] = set()
        for wl in wave_lists:
            seen.update(str(w) for w in (wl or []))
        ordered = [w for w in self.waves if str(w) in seen]
        extra = sorted(seen - {str(w) for w in self.waves})
        return ordered + extra

    def _restrict_to_waves(self, df, waves: list[str]):
        """Restrict *df* to *waves* on its ``t`` index level (GH #891).

        Row selection only -- never a groupby or a reducer, so it cannot
        collapse grain (cf. the #323 invariant that core aggregates nothing).
        Returns *df* unchanged when it carries no ``t`` level or already holds
        exactly the requested waves.

        **A request covering the whole country is a pass-through**, not a
        filter that happens to match everything.  Two reasons, and the second
        is not cosmetic: it keeps the ordinary ``Country.table()`` call byte-
        identical to its pre-#891 behaviour, and a row whose ``t`` is NULL
        stringifies to ``'nan'``, matches no requested wave, and would be
        silently DELETED by the filter on every serve -- turning a read-path
        restriction into data loss.  Deleting a null-keyed row is exactly the
        open complaint against ``groupby(dropna=True)`` at the grain collapse
        (``SkunkWorks/grain_aggregation_policy.org`` Section 3b); this code must
        not add a second instance of it.
        """
        if not isinstance(df, pd.DataFrame) or 't' not in (df.index.names or []):
            return df
        if {str(w) for w in waves} >= {str(w) for w in self.waves}:
            return df
        want = {str(w) for w in waves}
        have = df.index.get_level_values('t').astype(str)
        if set(have.unique()) <= want:
            return df
        out = df[have.isin(want)]
        out.attrs = dict(df.attrs)
        return out

    def _report_rebuild(self, method_name: str, miss_reason: str | None,
                        build_waves: list[str], cache_path: Path) -> Callable[[], None] | None:
        """Say why a table is being rebuilt from source (GH #920(a)).

        Called once, at the top of the rebuild descent, so a git checkout and
        a pip install signal identically (before this the only signal was the
        pip-only "DVC unavailable" log line).  Rules in
        :class:`CacheRebuildWarning`.  MECHANISM, not content: listed in
        ``_build_registry._EXCLUDED_CALLABLES`` (GH #908), so editing it
        moves no build fingerprint.

        The returned callback withdraws this attempt if the descent proves
        there was no configured producer (#381, #2624). An attempted build
        which actually fails retains the ordinary repeat diagnostic.
        """
        reason = miss_reason or "unknown"
        if reason.startswith("LSMS_NO_CACHE"):
            return  # requested, and expected on every call
        now = frozenset(str(w) for w in build_waves)
        available = []
        try:
            available = list(self.waves)
            expected = self._table_cache_hash(method_name, available)
        except Exception:  # never let the signal break a build
            expected = None
        # An auxiliary Date subset does not grow the ordinary coverage union.
        # Compare only actual rebuilds of this same selection, not an earlier
        # direct Country or disjoint Date request. Full builds, including the
        # managed Make reporter, keep the ordinary history.
        exact_date = (method_name == "interview_date"
                      and _CONVERSION_DATE_LOOKUP.get() is self
                      and now < frozenset(map(str, available)))
        # A new root cannot repeat another root's failed publication (#1935).
        # Writers replace the managed directory entry, so resolve its parent
        # without following an existing symlink at the output filename.
        try:
            destination = cache_path.parent.resolve() / cache_path.name
        except (OSError, RuntimeError, ValueError):
            try:
                destination = cache_path.absolute()
            except OSError:
                destination = cache_path
        key = (self.name, method_name, destination, now if exact_date else None)
        previous = _REBUILD_HISTORY.get(key)
        prev = (previous.waves if previous is not None and previous.expected == expected
                and not previous.completed else None)
        rebuild = _RebuildAttempt(expected, now if prev is None else (prev | now))
        _REBUILD_HISTORY[key] = rebuild

        def withdraw_unwired():
            # A nested request can already have replaced our entry. Never
            # withdraw its attempt or lose an earlier genuine failure.
            if _REBUILD_HISTORY.get(key) is rebuild:
                if previous is None:
                    del _REBUILD_HISTORY[key]
                else:
                    _REBUILD_HISTORY[key] = previous

        if exact_date:
            _CONVERSION_DATE_REBUILD.set(rebuild)
        waves_txt = f"{len(now)} wave(s) ({', '.join(sorted(now))})"
        if prev is not None and not now > prev:
            # An unsuccessful auxiliary selection missed again, or the
            # ordinary coverage union did not grow (#891).
            msg = (f"{self.name}/{method_name} is being rebuilt from source "
                   f"AGAIN in this process ({reason}); the previous rebuild "
                   f"covered the same waves with the same inputs, so its parquet "
                   f"was not written, was overwritten, or is not being read "
                   f"back.  Check that {cache_path} is "
                   f"writable and that its cache hash is stable between calls "
                   f"(GH #920).  Rebuilding {waves_txt}.")
            reason = f"repeat: {reason}"
        elif reason.startswith(_QUIET_REBUILD_REASONS):
            return withdraw_unwired
        else:
            msg = (f"Cache miss for {self.name}/{method_name} ({reason}): "
                   f"FULL REBUILD from source of {waves_txt}, not a cache read.")
        warnings.warn(CacheRebuildWarning(
            msg, country=self.name, table=method_name, reason=reason,
            waves=tuple(sorted(now))), stacklevel=4)
        return withdraw_unwired

    def _grain_reports_for_waves(self, reports: Any, waves: list[str]) -> Any:
        """The stamped grain reports about *waves*, or naming no wave (GH #1512).

        A reader served one wave must not be told, or under
        ``LSMS_GRAIN_STRICT`` failed, about another wave's collapse.  A stamped
        report may name the round or, under ``build_context``, the wave folder
        (Nigeria's ``2015-16`` holds ``2015Q3`` and ``2016Q1``), so either counts.
        The twin of ``replay_datetime_audit(waves=)``.
        """
        if not isinstance(reports, list):
            return reports
        keep = {str(w) for w in waves}
        keep |= {str(self.wave_folder_map.get(w, w)) for w in waves}
        return [r for r in reports
                if not isinstance(r, dict) or r.get("wave") is None
                or str(r["wave"]) in keep]

    def _read_l2_country_cache(self, method_name: str, cache_path: Path,
                               waves: list[str], *, _recover_unreadable: bool = True,
                               _borrowed_input: bool = False,
                               _food_empty_evidence: _FoodAcquiredEmptyEvidence | None = None,
                               _nigeria_w5_date_columns: bool = False,
                               _mali_prepared_crop_months: bool = False,
                               _ethiopia_prepared_crop_months: bool = False,
                               _wave_read_evidence: _wave_column_schema.CountryWaveReadEvidence | None = None
                               ) -> tuple[pd.DataFrame | None, list[str] | None, str | None]:
        """The L2-country READ GATE: serve ``var/<table>.parquet`` or say why not.

        Returns ``(df, covered, miss_reason)``:

        - a HIT is ``(df, covered, None)`` -- *df* is the parquet, replayed and
          restricted to *waves*, ready for ``_finalize_result``;
        - a MISS is ``(None, covered, reason)``.  *reason* names the miss for
          the user-visible fallback warning (GH #920(a)): one of
          ``"no parquet"``, ``"LSMS_NO_CACHE"``, ``"STALE: ..."``,
          ``"coverage: ..."`` or ``"read-error: ..."``.

        *covered* is the wave coverage the gate established for the parquet
        (``None`` when it was never consulted or is unknown).  The caller turns
        it into the rebuild's wave set with ``_union_waves`` (GH #891).  That
        union is deliberately NOT computed here: its ORDER is the cross-wave
        concat order of the build, so it shapes build content and must stay in
        the fingerprinted closure (GH #908 -- only mechanism moves).

        **MECHANISM, not content (GH #908).**  This method grades freshness,
        checks coverage and decides whether to serve a parquet some earlier
        build already wrote; it determines no byte of what a build writes.  It
        is therefore listed in ``_build_registry._EXCLUDED_CALLABLES``, like the
        primitives it calls (``cache_freshness``, ``_table_cache_hash``).  Until
        #908 this text was closure source inside the tagged
        ``_aggregate_wave_data``, so any edit to the gate moved every table's
        fingerprint and cold-rebuilt the corpus.  Keep it that way: anything
        that shapes what a BUILD produces belongs in the tagged closure, not
        here.  (The warm serve's ``map_index`` / ``_restrict_to_waves`` calls
        are read-path; both functions remain fingerprinted through their
        build-path call sites.)
        """
        if _borrowed_input and _recover_unreadable:
            raise ValueError('Borrowed Make input admission cannot evict a live cache')
        cache_exists = cache_path.exists()

        # v0.7.0/v0.8.0: best-effort cache read.  If a parquet exists
        # at cache_path AND is not stale, read it and return without
        # consulting DVC, the stage layer, or the wave loaders.
        #
        # v0.8.0 content-hash staleness: the parquet carries an
        # embedded ``lsms_cache_hash`` (see local_tools.to_parquet);
        # we recompute the expected hash from this country's per-wave
        # inputs and compare.  Classifications:
        #   - unverifiable (no computable hash) -> read (v0.7.0 behavior)
        #   - fresh        -> read
        #   - legacy       -> graded stale at this tier (GH #809, below)
        #   - stale        -> fall through and rebuild from source
        # Editing a wave's data_info.yml / wave module / _/<table>.py
        # script or a source .dta (via its DVC sidecar md5) flips the
        # hash and forces a rebuild.  ``assume_cache_fresh`` /
        # ``LSMS_NO_CACHE`` short-circuit this (handled elsewhere).
        #
        # This gate fixes the write-only-cache bug at the
        # `if not stage_infos:` branch of load_dataframe_with_dvc (which
        # wrote a parquet but never read it back) AND closes the same gap
        # for the outer exception handler that catches DvcException, which
        # also writes through `load_from_waves`.  See
        # SkunkWorks/dvc_object_management.org for the full design and
        # bench/results/ for empirical confirmation.  The returned
        # DataFrame is intentionally pre-finalize: `_aggregate_wave_data`
        # calls `_finalize_result` on it before returning to the user, so
        # kinship expansion, spelling normalization, and the
        # `_join_v_from_sample` augmentation still apply.
        if not cache_exists:
            return None, None, "no parquet"
        if _no_cache():
            return None, None, "LSMS_NO_CACHE"

        if not (_recover_unreadable or _borrowed_input):
            # Explicit legacy mode keeps its strict get_dataframe contract.
            return Country._inspect_l2_country_cache(self, method_name, cache_path, waves)

        # #1748: a replace can publish a different coverage manifest under
        # the SAME table hash. Admit, decode and replay one opened snapshot.
        try:
            stream = open(cache_path, 'rb')
        except OSError as error:
            if _borrowed_input:
                warnings.warn(f'v0.7.0 cache read failed for {method_name} '
                              f'({error!r}); leaving borrowed live input '
                              'unchanged and rebuilding privately',
                              UserWarning, stacklevel=3)
            else:
                warnings.warn(f'Cache open failed for {cache_path} ({error!r}); '
                              'rebuilding through the normal route',
                              UserWarning, stacklevel=3)
            return None, None, f"read-error: {error!r}"
        with stream:
            return Country._inspect_l2_country_cache(
                self, method_name, cache_path, waves, stream=stream,
                borrowed_input=_borrowed_input, food_empty_evidence=_food_empty_evidence,
                nigeria_w5_date_columns=_nigeria_w5_date_columns,
                mali_prepared_crop_months=_mali_prepared_crop_months,
                ethiopia_prepared_crop_months=_ethiopia_prepared_crop_months,
                wave_read_evidence=_wave_read_evidence)

    def _inspect_l2_country_cache(self, method_name, cache_path, waves, *,
                                  stream=None, borrowed_input=False, food_empty_evidence=None,
                                  nigeria_w5_date_columns=False,
                                  mali_prepared_crop_months=False,
                                  ethiopia_prepared_crop_months=False, wave_read_evidence=None):
        cache_expected_hash = self._table_cache_hash(method_name, waves)
        footer = None if stream is None else _CountryCacheFooter(stream)
        if ((self.name, method_name) == ("Ethiopia", "crop_production") and _date_strict()
                and not ethiopia_prepared_crop_months
                and (footer is None or b"lsms_make_inputs" in footer.metadata)):
            # A generic Make concatenator has no authority over Wave MONTH
            # receipts. Its coverage is also not an ordinary rebuild witness.
            return None, None, "no reviewed ordinary Ethiopia crop-month receipt"
        malawi_month_selected = (_malawi_ordinary_crop_month(self.name, method_name)
                                 and _MALAWI_CROP_MONTH[2] in waves)
        if malawi_month_selected and (footer is None or b"lsms_make_inputs" in footer.metadata):
            return None, None, "no reviewed ordinary Malawi 2016 crop-month receipt"
        freshness = (cache_freshness(cache_path, cache_expected_hash) if footer is None
                     else footer._country_hash_grade(cache_expected_hash))
        stale_reason = "STALE: stored content hash differs from the current inputs"
        # GH #809: at the COUNTRY tier, no hash means no evidence --
        # rebuild rather than trust-once-and-stamp.
        #
        # `legacy` was built for the v0.8.0 migration: a parquet that
        # PREDATES stamping is trusted once and re-stamped so the next
        # read is guarded.  A country-level `var/<table>.parquet` that a
        # `make` recipe wrote moments ago is not a legacy artefact -- it
        # is a build output that skipped the stamp, because a country
        # script's `to_parquet('../var/x.parquet')` passes no
        # `cache_hash=`.  Grading it `legacy` let a script that
        # disagrees with the framework become the served truth and then
        # made that permanent: the re-stamp writes the CURRENT expected
        # hash onto unverified content, so every later read grades
        # `fresh` and the evidence that anything was ever wrong is gone.
        # That is #808's instance (GhanaLSS `change_id`'s `_0` panel-id
        # convention beating `updated_ids`) and the reason a census of
        # hashless parquets finds nothing: laundering is indistinguishable
        # from a legitimate build after the fact.
        #
        # Scoped to THIS call site deliberately.  The two wave-tier
        # gates (`Wave._read_l2_wave_cache`, `Wave._fresh_script_parquet`,
        # both reached from `Wave.grab_data` -- `run_make_target` grades
        # nothing) must keep their
        # `legacy` grade: script-path L2-wave parquets are written
        # hashless BY DESIGN, so grading them stale would rebuild on
        # every read forever.  Those are handled by
        # `_evict_hashless_wave_caches` before each rebuild descent
        # (GH #479) -- a different mechanism for a different tier.
        #
        # Measured before landing: 0 of 376 warm country-level
        # parquets are hashless, so the immediate re-warm is nil; and a
        # deliberately de-stamped parquet rebuilds ONCE and then serves
        # from a stamped cache -- verified on a YAML-path table (China
        # `cluster_features`: 0.4s then 0.0s) and on the make-path class
        # the issue names (Cambodia `food_acquired`: 6.7s then 0.3s,
        # 0.2s), content identical to the pre-strip frame in both.
        if freshness == "legacy":
            freshness = "stale"
            stale_reason = "STALE: parquet carries no cache hash (GH #809)"
        # GH #891: a non-stale parquet is still only usable if it was
        # built from a superset of the requested waves.  Unknown
        # coverage (a pre-#891 parquet with no hash to corroborate it)
        # is treated as "covers a full-waves request only".
        explicit_coverage = None
        if footer is None:
            covered = self._cache_covers_waves(cache_path, waves, freshness)
        else:
            explicit_coverage = covered = footer._country_coverage_manifest()
            # Same legacy migration as _cache_covers_waves (#891).
            if covered is None and freshness == "fresh":
                covered = list(self.waves)
        if covered is None:
            coverage_ok = {str(w) for w in waves} == {str(w) for w in self.waves}
        else:
            coverage_ok = {str(w) for w in waves} <= {str(w) for w in covered}
        if freshness == "stale" or not coverage_ok:
            if freshness == "stale":
                reason = stale_reason
            else:
                built = covered if covered is not None else "unknown waves (no manifest)"
                reason = (f"coverage: parquet was built from {built}, "
                          f"request needs {sorted(map(str, waves))}")
            logger.debug(
                f"v0.8.0 cache MISS ({reason}): {method_name} at {cache_path}; "
                f"covers {covered}, request needs {sorted(waves)}"
            )
            # Eviction of hashless (script-written) wave parquets happens
            # once, just before the rebuild descent, so it also covers the
            # country-parquet-absent and LSMS_NO_CACHE paths (residual F1,
            # GH #479).
            return None, covered, reason

        if mali_prepared_crop_months:
            marker = (footer.metadata.get(_MALI_PREPARED_CROP_MONTHS_KEY)
                      if footer is not None else None)
            if marker is None or freshness != "fresh":
                return None, covered, "STALE: no reviewed Mali prepared Make receipt"
            dates = footer._country_datetime_stamp()
            if (not isinstance(dates, list)
                    or marker != _mali_crop_month_make_stamp(dates)
                    or sorted(explicit_coverage or ()) != sorted(_MALI_CROP_MAKE_WAVES)):
                raise DatetimeParseError(
                    "Mali/crop_production: malformed or changed prepared Make receipt.")


        if ethiopia_prepared_crop_months:
            marker = (footer.metadata.get(_ETHIOPIA_PREPARED_CROP_MONTHS_KEY)
                      if footer is not None else None)
            if marker is None or freshness != "fresh":
                return None, covered, "STALE: no reviewed Ethiopia prepared Make receipt"
            dates = footer._country_datetime_stamp()
            if (not isinstance(dates, list)
                    or marker != _ethiopia_crop_month_make_stamp(dates)
                    or sorted(explicit_coverage or ()) != sorted(_ETHIOPIA_CROP_MAKE_WAVES)):
                raise DatetimeParseError(
                    "Ethiopia/crop_production: malformed or changed prepared Make receipt.")

        if malawi_month_selected:
            _require_crop_month_reports(footer._country_datetime_stamp(),
                                        {_MALAWI_CROP_MONTH[2]: _MALAWI_CROP_MONTH[2]}, self.name)

        # GH #675: the hash covers the inputs the build DECLARED, not what it
        # managed to read.  A parquet whose build dropped an unreadable sub-df
        # that cost a REQUIRED column is graded here: a miss (rebuild) once
        # the source is readable again, at most once per process; otherwise
        # served with a DegradedCacheWarning after the read below.
        build_drops = (read_parquet_build_drops(cache_path) if footer is None
                       else footer._country_dropped_builds())
        verdict, degraded_reason = _degraded_cache_verdict(
            build_drops, (self.name, method_name))
        if verdict == "rebuild":
            logger.debug(f"GH #675 cache MISS ({degraded_reason}): {method_name} at {cache_path}")
            return None, covered, degraded_reason

        def _serve_cached():
            if stream is not None:
                cached_df, read_error, observed = _read_open_country_parquet_cache(
                    cache_path, stream)
                if read_error is not None:
                    # Close before possible removal (notably on Windows).
                    stream.close()
                    if borrowed_input:
                        warnings.warn(f'v0.7.0 cache read failed for {method_name} '
                                      f'({read_error!r}); leaving borrowed live input '
                                      'unchanged and rebuilding privately',
                                      UserWarning, stacklevel=3)
                    else:
                        _reject_unreadable_cache(cache_path, observed, read_error)
                    return None, covered, f'read-error: {read_error!r}'
            else:
                # Explicit legacy mode retains its old strict decoder and
                # outer error/miss policy, without unlink.
                cached_df = get_dataframe(cache_path)
            cached_df = map_index(cached_df)
            # GH #323: this parquet was written POST-collapse, so its
            # index is unique and _normalize_dataframe_index can never
            # re-detect the loss.  Replay what the cold build that
            # produced it recorded -- otherwise the warning is a
            # cold-build-only event and the loss is invisible on every
            # warm read, which is exactly how #323 survived its first fix.
            _replay_grain_audit(
                self._grain_reports_for_waves(
                    read_parquet_grain_audit(cache_path) if footer is None
                    else footer._country_grain_stamp(), waves),
                self.name, method_name,
            )
            # GH #1045: the date-parse report, by the same argument -- filtered
            # to the waves served, so a 2019-20 request is not told (or, under
            # LSMS_DATE_STRICT, failed) about a 2008-09 defect.
            replay_datetime_audit(
                read_parquet_datetime_audit(cache_path) if footer is None
                else footer._country_datetime_stamp(), self.name, method_name, waves=waves,
            )
            _replay_missing_code_stamp(cache_path, self.name, method_name, waves=waves,
                                       all_waves=_missing_codes.wave_folders(self))
            # GH #675: still degraded and not healable now -- serve, loudly.
            _warn_degraded_serve(self.name, method_name, build_drops, cache_path)
            # GH #809: there is deliberately NO trust-once-and-stamp
            # here any more.  A hashless country parquet is graded
            # `stale` above and never reaches this branch, so the
            # only parquets served from here are ones whose stored
            # hash we checked (`fresh`) or whose inputs we could not
            # enumerate (`unverifiable`, which stamps nothing
            # precisely because it has nothing to assert).  Stamping
            # the current expected hash onto unverified content is
            # what made the defect permanent rather than transient.
            logger.debug(
                f"v0.8.0 cache read ({freshness}): {method_name} "
                f"from {cache_path}"
            )
            # GH #891/#892: the parquet may cover MORE waves than
            # were asked for.  Requested-wave semantics are enforced
            # here, on the serve path -- nothing downstream filters.
            selected = self._restrict_to_waves(cached_df, waves)
            # Review the strict Make and ordinary receipts as distinct owners
            # of the same-open file. Neither augments the other's evidence.
            if (nigeria_w5_date_columns and (self.name, method_name) == ('Nigeria', 'interview_date')
                    and not borrowed_input and freshness == 'fresh' and footer is not None
                    and explicit_coverage == list(self.waves)
                    and _BUILD_DROPS_KEY not in footer.metadata
                    and b'lsms_make_inputs' in footer.metadata
                    and footer.metadata.get(_NIGERIA_W5_DATE_COLUMNS_KEY)
                        == _nigeria_w5_date_shape_stamp(cache_expected_hash)):
                selected = _nigeria_w5_select_date_columns(selected, waves)
            elif (freshness == 'fresh' and footer is not None and not borrowed_input
                    and explicit_coverage
                    and set(waves) < set(self.waves)
                    and set(explicit_coverage) <= set(self.waves)
                    and _BUILD_DROPS_KEY not in footer.metadata
                    and b'lsms_make_inputs' not in footer.metadata):
                empty, no_builder = {}, False
                if (_wave_column_schema.EMPTY_KEY in footer.metadata
                        and os.getenv('LSMS_BUILD_BACKEND', 'dvc').lower() == 'dvc'):
                    empty, no_builder = footer._country_empty_yaml_waves()
                absent = (footer._country_structurally_absent_waves()
                          if _wave_column_schema.ABSENT_KEY in footer.metadata else frozenset())
                columns = footer._country_wave_columns()
                selected = self._select_ordinary_wave_columns(
                    method_name, selected, waves, explicit_coverage, columns,
                    empty=empty, no_builder=no_builder, absent=absent)
                if wave_read_evidence is not None:
                    wave_read_evidence.frame = selected
                    wave_read_evidence.generation = cache_expected_hash
                    wave_read_evidence.coverage = tuple(explicit_coverage)
                    wave_read_evidence.proved = frozenset((columns or {}).keys() | empty.keys() | absent)
                    wave_read_evidence.receipts_valid = all(
                        footer.metadata.get(key) is None or bool(receipt)
                        for key, receipt in ((_wave_column_schema.KEY, columns),
                                             (_wave_column_schema.EMPTY_KEY, empty),
                                             (_wave_column_schema.ABSENT_KEY, absent)))
                    if wave_read_evidence.receipts_valid and not set(waves) <= wave_read_evidence.proved:
                        wave_read_evidence.receipts_valid = _wave_column_schema.country_receipts_match_open_frame(
                            cached_df, explicit_coverage, columns, empty, absent)
            if (food_empty_evidence is not None and method_name == 'food_acquired'
                    and not borrowed_input and freshness == 'fresh' and footer is not None
                    and explicit_coverage and food_empty_evidence.requested == frozenset(waves)
                    and _BUILD_DROPS_KEY not in footer.metadata
                    and b'lsms_make_inputs' not in footer.metadata
                    and _typed_food_acquired_empty(selected, self._materialization_entry(method_name))):
                proved = footer._country_food_acquired_direct_empty_waves()
                if (food_empty_evidence.requested <= proved <= set(explicit_coverage)
                        and proved <= set(self.waves)):
                    food_empty_evidence.frame = selected
            return selected, covered, None

        if stream is not None:
            # No policy/schema/index/audit exception is a decode miss.
            return _serve_cached()
        try:
            return _serve_cached()
        except (OSError, ArrowInvalid) as cache_read_error:
            # Original1071 pre-tranche behavior for the deferred live Other
            # owner only. In particular ParquetFormatError remains fatal.
            warnings.warn(
                f"v0.7.0 cache read failed for {method_name} "
                f"({cache_read_error!r}); rebuilding from source",
                category=UserWarning, stacklevel=3)
            return None, covered, f"read-error: {cache_read_error!r}"

    def _read_assumed_fresh_cache(self, method_name: str,
                                  waves: list[str]) -> pd.DataFrame | tuple | None:
        """The ``assume_cache_fresh`` short-circuit: ``var/<table>.parquet``
        served WITHOUT a hash check, or a miss to take the ordinary path.

        An unreadable-cache miss carries (None, saved coverage, reason) to
        this SAME invocation's normal loader; no state survives the call.

        A hit is returned pre-finalize, restricted to *waves* where the #891
        manifest says it covers them; ``_aggregate_wave_data`` finalizes it.
        Neither the content hash nor the GH #675 degraded grade is consulted
        -- that is the contract (CLAUDE.md "Cache Behavior", limitation (c)).

        **MECHANISM, not content (GH #1040).**  It decides whether to serve a
        parquet some earlier build wrote and determines no byte of what a build
        writes, so it is listed in ``_build_registry._EXCLUDED_CALLABLES``, like
        :meth:`_read_l2_country_cache` (GH #908).  Until #1040 this was closure
        text inside the tagged ``_aggregate_wave_data``.  (``map_index`` and
        ``_restrict_to_waves`` stay fingerprinted through their build-path
        call sites.)
        """
        # Validate before any cache hit or cold producer. A valid
        # assume_cache_fresh call still deliberately bypasses input hashes.
        _ = self._country_cache_dependencies
        if (not getattr(self, "assume_cache_fresh", False)
                or method_name in JSON_CACHE_METHODS):
            return None
        parquet_path = data_root(self.name) / "var" / f"{method_name}.parquet"
        if not parquet_path.exists():
            return None

        # #892/#1748: skip hash/degradation, but grade coverage and decode
        # from the same opened file. A legacy missing manifest permits only
        # a whole-country request, just as before.
        try:
            stream = open(parquet_path, 'rb')
        except FileNotFoundError:
            return None
        except OSError:
            if set(waves) != set(self.waves):
                return None
            raise
        with stream:
            footer = _CountryCacheFooter(stream)
            if ((self.name, method_name) == ("Ethiopia", "crop_production") and _date_strict()
                    and b"lsms_make_inputs" in footer.metadata):
                return None  # skipping the hash does not authorize generic Make proof
            malawi_month_selected = (_malawi_ordinary_crop_month(self.name, method_name)
                                     and _MALAWI_CROP_MONTH[2] in waves)
            if malawi_month_selected and b"lsms_make_inputs" in footer.metadata:
                return None
            covered = footer._country_coverage_manifest()
            if not ((covered is not None and set(map(str, waves)) <= set(map(str, covered)))
                    or (covered is None and set(waves) == set(self.waves))):
                logger.debug(
                    f"assume_cache_fresh short-circuit SKIPPED (coverage): "
                    f"{method_name} covers {covered}; request needs {sorted(waves)}"
                )
                return None

            if malawi_month_selected:
                _require_crop_month_reports(footer._country_datetime_stamp(),
                                            {_MALAWI_CROP_MONTH[2]: _MALAWI_CROP_MONTH[2]}, self.name)
            frame, error, observed = _read_open_country_parquet_cache(
                parquet_path, stream)
            if error is not None:
                stream.close()
                _reject_unreadable_cache(parquet_path, observed, error)
                return None, covered, f'read-error: {error!r}'

            frame = map_index(frame)
            if covered is not None:
                frame = self._restrict_to_waves(frame, waves)
            # GH #1066: replay stored evidence without asserting freshness.
            # Clear both ledgers before a strict grain report can raise.
            _GRAIN_LEDGER.pop((self.name, method_name), None)
            _DATETIME_LEDGER.pop((self.name, method_name), None)
            _replay_grain_audit(
                self._grain_reports_for_waves(
                    footer._country_grain_stamp(), waves),
                self.name, method_name,
            )
            replay_datetime_audit(footer._country_datetime_stamp(),
                                  self.name, method_name, waves=waves)
            _replay_missing_code_stamp(parquet_path, self.name, method_name, waves=waves,
                                       all_waves=_missing_codes.wave_folders(self))
            return frame

    def _evict_hashless_wave_caches(self, method_name: str) -> None:
        """Delete L2-wave parquets for *method_name* with no embedded hash.

        Hashless Wave outputs cannot self-invalidate. Trusting them on the
        Country rebuild descent could re-serve stale data, and stamping
        them from a read would mask it permanently (v0.8.0 CRITICAL-2).
        Deleting them forces the descent's ``grab_data`` to run the recipe.
        Stamped parquets, including YAML outputs and the opted-in Uganda
        crop scripts, have their own Wave gates and are left alone.

        Never unlink while another call holds the shared lock. Even a
        rejected file could be replaced between inspection and unlink. The
        wave read gate rejects those files for this call instead (GH #1748).
        """
        if method_name in JSON_CACHE_METHODS:  # committed: no wave file to share
            return self._delete_hashless_wave_caches(method_name)
        lock = _build_lock(self, method_name)
        with _build_turns.rebuild(lock) as others:
            if not others and _build_turns.deferred(lock) is None:
                self._delete_hashless_wave_caches(method_name)

    def _delete_hashless_wave_caches(self, method_name: str) -> None:
        """Physical eviction when there is no concurrent builder."""
        country_root = data_root(self.name)
        # Glob matches round-name dirs too (Nigeria 2012Q3/, 2013Q1/),
        # mirroring clear_cache's discovery.
        for p in country_root.glob(f"*/_/{method_name}.parquet"):
            if p.parent.parent.name in ("_", "var"):
                continue
            try:
                if read_parquet_cache_hash(p) is None:
                    p.unlink()
                    logger.debug(f"v0.8.0 evicted hashless stale wave cache: {p}")
            except OSError:
                pass

    def _wave_file_is_current(self, path: Path, method_name: str, *, footer=None) -> bool:
        """Does *path*'s launch stamp name the current inputs of all its visits?

        The stamp names inputs, not what the script managed to read, so this
        never spares a file on its own: see :meth:`_evict_hashless_wave_caches`.
        Never for a table with declared ``Cache Dependencies`` (the stamp does
        not cover the sibling table), nor under ``LSMS_NO_CACHE`` in a country
        with no ``_/Makefile``, where the eviction is what makes the lever
        rebuild (GH #479); elsewhere the Wave gate itself applies the lever.
        Nor a wave whose script this build runs itself (GH #1831): such builds
        read a private copy, so nobody loses the public one, and only an own
        copy lets the country file be published under its guard.
        """
        folder = path.parent.parent.name
        owned = _OWNED_WAVE_SCOPE.get()
        if (method_name in self._country_cache_dependencies
                or (_no_cache() and not (self.file_path / "_" / "Makefile").exists())
                or (owned is not None and owned.country is self
                    and owned.table == method_name and folder in owned.scripts)):
            return False
        visits = [self[w] for w in self.waves
                  if self.wave_folder_map.get(w, w) == folder
                  and method_name in self[w].data_scheme]
        try:
            if footer is None:
                with open(path, "rb") as stream:
                    footer = _CountryCacheFooter(stream)
            return bool(visits) and all(
                _script_wave_key(visit, method_name) is not None
                and _wave_stamp_refusal(footer, visit, method_name, after_build=True) is None
                for visit in visits)
        except (OSError, ValueError):  # unreadable: evict it, as before
            return False

    def _evict_stale_country_cache(self, method_name: str) -> None:
        """Delete the L2-country parquet before the COUNTRY-level fallback runs.

        The country tier's twin of :meth:`_evict_hashless_wave_caches`, and it
        exists for the same reason one tier down: ``make`` is not a reliable
        judge of whether its own output is current, so the only way to stop it
        handing back an artefact it did not build is to remove the artefact.

        **GH #866.**  ``run_make_target(method_name, wave=None)`` runs
        ``make -s <data_root>/<C>/var/<table>.parquet`` and then returns the
        first candidate path that ``exists()``.  With the target already on
        disk, make has two ways to do nothing and exit 0 -- and both were
        being read as success:

        - **no rule for the target** -> ``... is up to date``, exit 0.  Five
          cells: Nigeria ``crop_production``, ``livestock``,
          ``people_last7days``, ``plot_inputs``, ``plot_labor``.
        - **a rule, but mtime-skipped** -> a `data_scheme.yml` / country-module
          edit moves the content hash without touching any prerequisite, so
          make judges the target current.  Four cells: Ethiopia ``nutrition``,
          EthiopiaRHS ``community_prices``, GhanaLSS ``nutrition``, Nigeria
          ``anthropometry``.

        Either way ``try_script`` -- the ONLY caller of a country's
        ``_/<table>.py`` -- is never reached, the stale frame is served, and
        the descent then writes it back stamped with the CURRENT expected hash.
        That last step is what makes the defect permanent and invisible: every
        later read grades ``fresh``, so a census of the corpus finds nothing.
        Nigeria ``livestock`` was reproduced going 23,196 rows -> 5 rows served
        and re-stamped with the correct hash.

        Removing the file closes both forms **by construction** -- neither "up
        to date" nor an mtime skip is reachable for a target that does not
        exist -- where detecting one of them would not close the other.

        Called from exactly one place: immediately before the country fallback
        in ``load_from_waves``, and only when the caller passed
        ``evict_country_cache=True``.  That placement is load-bearing, not
        tidiness.  **13 Make rules across 12 countries consume a
        library-managed ``var/*.parquet`` as a PREREQUISITE**, so deleting one
        is not a local operation: ``Tanzania/_/Makefile:43`` needs
        ``$(VAR_DIR)/cluster_features.parquet``, which is itself rule-less, so
        deleting *that* and failing the rebuild would leave Tanzania's whole
        food chain's make target hard-failing with ``No rule to make target``.
        The country fallback is reached only when NO wave produced rows, so a
        wave-produced table like ``cluster_features`` can never be deleted here
        and that hazard is unreachable.  Evicting at the read gate instead --
        i.e. for any stale country parquet -- would have walked straight into
        it.
        """
        if method_name in JSON_CACHE_METHODS:
            # Belt and braces.  No JSON-tier caller passes the flag, and
            # `load_with_dvc_cache` routes these to `load_json_cache` before
            # `load_dataframe_with_dvc` runs -- but `panel_ids.json` is a
            # committed SOURCE (GH #914), and reasoning about reachability is
            # how that got broken once already.  Assert "never deletes", not
            # "never reached".
            return
        cache_path = data_root(self.name) / "var" / f"{method_name}.parquet"
        try:
            cache_path.unlink(missing_ok=True)
        except OSError as error:
            # Not silent.  If the removal fails we are about to hand `make` the
            # very file the gate refused, i.e. the defect is live again for this
            # read -- and the descent will then re-stamp it.  "The fix did not
            # apply" and "the fix applied" must not look the same.
            warnings.warn(
                f"GH #866: could not evict the stale country cache at "
                f"{cache_path} ({error!r}); the {self.name}/{method_name} "
                f"build may serve and re-stamp stale data",
                category=UserWarning,
                stacklevel=2,
            )
            return
        logger.debug(
            f"GH #866 evicted stale country cache before make/script fallback: "
            f"{cache_path}"
        )

    def _assert_built_required_columns(self, df: Any, method_name: str,
                                       scheme_entry: Any,
                                       is_script_path: bool, *, successful_empty: bool = False) -> None:
        """Check required membership after the real finalizer.

        Script-path omissions can indicate a stale hashless wave parquet
        (GH #479). Successful empty YAML answers also retain their original
        schema and must pass this check before being served (GH #1292).

        Hashless script wave parquets historically could silently
        union a divergent per-era schema (e.g. GhanaLSS ``food_acquired`` served
        without its declared ``Quantity`` column).  This converts that silent
        wrong-data outcome into a loud, actionable error.

        Scope and safety:
        - Normally only *script-path* tables are checked (built by a ``_/{table}.py``
          wave script / country concatenator or ``materialize: make``); pure
          YAML-path populated tables self-invalidate per-wave and are skipped.
          ``successful_empty`` additionally checks an original no-write answer.
        - Called POST-``_finalize_result`` (see the call site), so kinship-
          decomposed columns (``Generation``/``Distance``/``Affinity``, added
          from ``Relationship`` by ``_expand_kinship``) and the joined ``v``
          level are already present -- no false positives from finalize-derived
          fields.
        - ``optional: true`` columns are exempt (genuinely-unavailable data).
        A correct build always emits every required declared column -- the same
        contract ``test_declared_columns_present`` enforces -- so this never
        breaks a healthy build; it only fires on a malformed (stale-cache) one.
        """
        if not (is_script_path or successful_empty) or not isinstance(df, pd.DataFrame):
            return
        if not isinstance(scheme_entry, dict):
            return
        # Parse declared (non-optional) columns exactly as diagnostics /
        # test_declared_columns_present do (skip index/materialize/etc. keys).
        required = _required_scheme_columns(scheme_entry)
        present = set(map(str, df.columns)) | set(
            n for n in df.index.names if n is not None
        )
        missing = [c for c in required if c not in present]
        if missing:
            if successful_empty:
                raise RuntimeError(
                    f"{self.name}/{method_name}: successful empty YAML result is missing "
                    f"required declared column(s) {missing} after finalization "
                    f"(built columns: {sorted(map(str, df.columns))}). "
                    "Check the wave configuration and source columns; an empty "
                    "answer must preserve its original required schema."
                )
            raise RuntimeError(
                f"{self.name}/{method_name}: freshly-built table is missing "
                f"required declared column(s) {missing} (built columns: "
                f"{sorted(map(str, df.columns))}). For a script-path table "
                f"this almost always means a STALE script-written wave "
                f"parquet shadowed a wave-script fix (residual cache hazard, "
                f"GH #479) -- run `lsms-library cache clear --country "
                f"{self.name}` and rebuild. If the released files of these rounds "
                f"do not hold the column, list it in {self.name}/_/absent_columns.yml; "
                f"if the country never has it, mark it `optional: true` in "
                f"{self.name}/_/data_scheme.yml."
            )

    def _is_script_path(self, method_name: str, materialize_backend: str | None,
                        waves: list[str]) -> bool:
        """Is ``method_name`` built by a script rather than the YAML path?

        True when the table declares ``materialize: make``, has a country-level
        ``_/{table}.py`` concatenator, or has a wave-level ``{wave}/_/{table}.py``
        script in any of ``waves`` (run through run_make_target's wave-script
        fallback -- GhanaLSS ``food_acquired`` since GH #808 is exactly this:
        seven wave scripts, no make flag, no country script).  Wave folders are
        resolved through ``wave_folder_map`` (Tanzania ``2008-15``, Nigeria
        round dirs), the same way ``run_make_target`` resolves them, so a
        mapped label is found where ``file_path / label`` would miss it.
        Deliberately a pure path probe: it does NOT build ``Wave`` objects
        (``self[wave]``) -- the cache-hit paths this feeds must not touch a
        wave, and ``tests/test_dvc_caching.py`` pins that with a
        ``__getitem__`` that raises.  Consumed by
        ``_assert_built_required_columns``.
        """
        if materialize_backend == "make":
            return True
        if (self.file_path / "_" / f"{method_name}.py").exists():
            return True
        folder_map = getattr(self, "wave_folder_map", None) or {}
        return any((self.file_path / folder_map.get(w, w) / "_" / f"{method_name}.py").exists()
                   for w in waves)

    def _proven_absent(self, method_name: str, waves: list[str] | None) -> bool:
        """Whether a strict subset of waves is answered 0 rows by declaration.

        No requested wave declares the table and no country builder can make
        it: the same test as ``absent_subset_frame`` inside
        ``_aggregate_wave_data``, stated here for the dispatch above it, which
        must not edit that fingerprinted closure.  ``False`` wherever a make
        rule cannot be inspected (GH #1099).
        """
        if waves is None:
            return False
        requested = {str(w) for w in waves}
        if (not requested
                or not requested < {str(w) for w in self.waves}
                or method_name not in self.data_scheme
                or method_name in JSON_CACHE_METHODS):
            return False
        return not self._legacy_can_build(method_name, waves)

    def _legacy_can_build(self, method_name: str, waves: list[str] | None) -> bool:
        """Can the legacy path build ``method_name`` for *waves*?

        A requested wave declares the table, or the country level has a rule or a script
        for it; ``True`` wherever a make rule cannot be inspected, so a table this cannot
        answer for keeps its route.  ``False`` is the case a derived table must not fall
        through: the legacy path could only answer 0 rows on a subset, which reads a failed
        build as absence, or "Could not materialize", which hides the cause (GH #1516).
        Measured on the 38 countries that have a config: no country has a legacy route for
        ``household_characteristics``, and four have one for a food table (CotedIvoire,
        Nigeria, Tanzania, Togo).  Asked directly on a cold root, none of those ten cells
        built a row.
        """
        requested = self.waves if waves is None else waves
        if any(method_name in self[w].data_scheme for w in requested):
            return True
        if ((self.file_path / "_" / "Makefile").exists()
                and not shutil.which("make", path=_script_subprocess_env().get("PATH"))):
            return True
        return self._has_country_builder(method_name)

    def _warn_legacy_fallback(self, table: str, source: str, exc: Exception) -> None:
        """A derivation failed and the country's own build is about to answer for it."""
        warnings.warn(
            f"{self.name}/{table}: deriving it from {source} failed "
            f"({type(exc).__name__}: {exc}), so the country's legacy build is being tried "
            f"instead.  What it serves is not the derived table.",
            LegacyFallbackWarning, stacklevel=4)

    def _select_ordinary_wave_columns(self, method_name, frame, waves, coverage, evidence,
                                      *, empty, no_builder, absent):
        """Use selected producer proofs without running Wave or Make."""
        wanted = set(map(str, waves))
        selected_empty = wanted & empty.keys()
        if (method_name == 'cluster_features' and selected_empty
                and not self._ordinary_schema_absence_scope(method_name, waves)):
            return frame

        def combine_empty(emissions):
            if no_builder or self._reviewed_cluster_empty_without_builder(method_name):
                return _constructed_wave_empty(emissions)
            return frame

        def combine_with_absence(emissions):
            # The historical no-builder bit does not see a new alternate
            # Make entrypoint or inherited directives. They cannot extend
            # an empty schema across an absent visit.
            cfg = self.file_path / '_'
            if no_builder and (
                    any(os.path.lexists(cfg / name) for name in ('Makefile', 'makefile', 'GNUmakefile'))
                    or any(os.getenv(key) for key in (
                        'MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS', 'MAKEOVERRIDES'))):
                return frame
            if method_name not in _STOCK_EXPLICIT_YAML_TABLES:
                for w in waves:
                    if str(w) not in selected_empty:
                        continue
                    wave = self[w]
                    if (type(wave) is not Wave or Wave.__getattr__ is not _STOCK_DYNAMIC_YAML_GETATTR
                            or Wave.__getattribute__ is not object.__getattribute__
                            or method_name in vars(wave)
                            or any(method_name in vars(cls) for cls in Wave.__mro__)):
                        return frame
                    grabber = wave.grab_data
                    getter = getattr(wave, method_name, None)
                    if (getattr(grabber, '__func__', None) is not _STOCK_EXPLICIT_YAML_GRABBER
                            or getattr(grabber, '__self__', None) is not wave
                            or getattr(getter, '_ordered_column_supplier', None)
                               is not _wave_column_schema.DirectYAMLSchemaOrigin):
                        return frame
            return combine_empty(emissions)

        projection = frame
        if absent & wanted:
            narrowed = _wave_column_schema.select(
                frame, waves, coverage, evidence, empty=empty, absent=absent,
                combine_empty=combine_with_absence if selected_empty else None)
            if (narrowed is not frame
                    and self._ordinary_schema_absence_scope(method_name, coverage)):
                projection = narrowed
        if projection is frame:
            projection = _wave_column_schema.select(
                frame, waves, coverage, evidence, empty=empty,
                combine_empty=combine_empty if no_builder or selected_empty else None)
        # A stock receipt cannot describe a live override. Check empty
        # witnesses as well as positive emissions, on both ordinary routes.
        if (projection is not frame and method_name in _STOCK_EXPLICIT_YAML_TABLES
                and any(not _stock_explicit_yaml_wrapper(method_name, self[w])
                        for w in waves if str(w) in (evidence or {}) or str(w) in selected_empty)):
            return frame
        return projection

    def _reviewed_cluster_empty_without_builder(self, method_name):
        if ((self.name, method_name) != ('Malawi', 'cluster_features')
                or sys.platform != 'linux'):
            return False
        env = _script_subprocess_env()
        if any(env.get(name) for name in (
                'MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS', 'MAKEOVERRIDES')):
            return False
        make = shutil.which('make', path=env.get('PATH'))
        if not make:
            return False  # the cold route also withholds the original empty schema
        try:
            if not Path(make).samefile('/usr/bin/make'):
                return False
        except OSError:
            return False
        makefile = self.file_path / '_' / 'Makefile'
        return (makefile.is_file()
                and _wave_leaf_make_digest(makefile) == _MALAWI_CLUSTER_EMPTY_MAKE_DIGEST)

    def _ordinary_schema_absence_scope(self, method_name: str, waves) -> bool:
        """Conservative structural check, never probe or run a producer."""
        if type(self) is not Country or os.getenv('LSMS_BUILD_BACKEND', 'dvc').lower() != 'dvc':
            return False
        cfg = self.file_path / '_'
        try:
            entry = self._materialization_entry(method_name)
            backend = entry.get('materialize') if isinstance(entry, dict) else None
            fallback = (self.resources or {}).get('Country Fallback Scripts', ())
            # A mixed selection with a proved, nonempty ordinary Wave has
            # returned before country fallback. A Makefile alone is not an
            # alternate owner for that route. Explicit Country owners stay out.
            if (not cfg.is_dir() or cfg.is_symlink()
                    or isinstance(backend, str) and backend.lower() == 'make'
                    or os.path.lexists(cfg / f'{method_name}.py')
                    or isinstance(fallback, list) and method_name in fallback
                    or any(self._resolve_materialize_stages(method_name, [w]) for w in waves)):
                return False
            # A changed root or nested dvc.yaml need not change the ordinary
            # table hash. Do not let a memoized empty Stage inventory decide
            # this receipt, even when the rest of the warm read is unchanged.
            stages = _read_materialize_stage_map(str(self.file_path.parent))
            return (self.name, None, method_name) not in stages and not any(
                (self.name, w, method_name) in stages for w in waves)
        except Exception:
            return False  # An uncertain alternate route supplies no absence authority.

    def _has_country_builder(self, method_name: str) -> bool:
        """Can the COUNTRY level build ``method_name``?  GH #1039.

        True when the country ships a ``_/{table}.py`` script (``try_script``
        runs it; the ``%.parquet: %.py`` catch-alls match it too), or when its
        ``_/Makefile`` has a rule for ``$(VAR_DIR)/{table}.parquet``.  Asked
        under ``LSMS_BUILD_BACKEND=make``, for a ``materialize: make`` table,
        and after a cache miss for an absent-wave subset (GH #1099).  The
        former route used to go straight to ``run_make_target`` at the
        country level, so a table with wave scripts and NO country rule --
        Tanzania ``food_acquired`` since #836 deleted its dead concatenator,
        and 71 more cells measured on 2026-10-19 -- could not be built at all
        (``Could not materialize``, or an empty frame where the country has no
        Makefile), and on a warm root it served whatever ``var/{table}.parquet``
        was lying there, because make answers "nothing to be done" for an
        existing target it has no rule for.  When this returns False the
        caller builds from the waves instead (@ligon's ruling on #1039: the
        framework is authoritative, #788).

        **Rule presence is asked of make, not parsed out of the Makefile.**
        Grouped targets (Uganda ``nutrition.parquet fct.parquet: ...``),
        pattern rules and ``$(VAR_DIR)`` expansion all defeat a regex.  The
        probe is ``make -n`` for the target under a FRESH EMPTY root, so an
        existing parquet can never answer for the rule (#866's measurement
        method), with ``LC_ALL=C`` so the message is parseable.  Only GNU
        make's own "No rule to make target '<the probe target>'" counts as
        absence; a missing PREREQUISITE ("..., needed by ...") means the rule
        exists, and any other failure or timeout keeps the legacy route, so a
        country rule that exists and is broken still fails loudly rather than
        being silently replaced by the waves.  Without ``make`` on PATH only
        the script can build at the country level.

        Excluded from the build fingerprint
        (``_build_registry._EXCLUDED_CALLABLES``): it selects a builder and
        determines no byte of any hashed parquet.  The from-waves route it
        selects is NOT cache-free -- its YAML waves read, write and hash-stamp
        L2-wave parquets through ``Wave.grab_data`` (measured, GhanaSPS
        ``crop_production``, red team r1) -- but those bytes are exactly what
        the default backend builds and are fingerprinted where that code
        lives, and the make backend writes no L2-country parquet.

        **Memoised per instance and table -- COMPLETED answers only** (GH
        #1218 / PR #1221 follow-up).  When the probe cannot run (an
        ``OSError`` such as a fork failure on a crowded node, or its timeout)
        the answer is the fail-safe True for THAT call only, and the next call
        probes again.  Memoising the fail-safe made one transient fault last
        for the instance's lifetime: under ``LSMS_BUILD_BACKEND=make`` later
        requests then served a rule-less ``var/`` (Burkina Faso
        ``interview_date(waves=['2014'])``: 21,028 rows of 2018-19 instead of
        0).  So one request may still see True and then False; what keeps the
        constructed empty frame out of the cache is the marker guard
        (``_CONSTRUCTED_EMPTY_ATTR``), not this memo.
        """
        memo = vars(self).setdefault("_country_builder_memo", {})
        if method_name in memo:
            return memo[method_name]
        answer = self._probe_country_builder(method_name)
        if answer is None:
            return True             # fail-safe, not memoised: re-probe next call
        memo[method_name] = answer
        return answer

    def _probe_country_builder(self, method_name: str) -> bool | None:
        """The uncached rule probe behind :meth:`_has_country_builder`;
        ``None`` when the ``make -n`` probe could not complete."""
        country_dir = self.file_path / "_"
        if (country_dir / f"{method_name}.py").exists():
            return True

        def absent(why: str) -> bool:
            logger.info(
                f"GH #1039: {self.name}/{method_name} is `materialize: make` "
                f"but has no country-level builder ({why}, no "
                f"_/{method_name}.py); building it from its waves (the "
                f"framework is authoritative, #788).")
            return False

        if not (country_dir / "Makefile").exists():
            return absent("no _/Makefile")
        env = _script_subprocess_env()
        if not shutil.which("make", path=env.get("PATH")):
            return absent("make is not on PATH")
        env.update(LC_ALL="C", LANGUAGE="C")
        with tempfile.TemporaryDirectory(prefix="lsms_rule_probe_") as tmp:
            # ``COUNTRY`` in every country Makefile is the basename of ``..``,
            # so the probe spells the target with the directory name.
            var_dir = Path(tmp) / self.file_path.name / "var"
            target = var_dir / f"{method_name}.parquet"
            env["LSMS_DATA_DIR"] = tmp
            cmd = ["make", "-n", f"LSMS_DATA_ROOT={tmp}", f"VAR_DIR={var_dir}",
                   str(target)]
            try:
                probe = subprocess.run(cmd, cwd=country_dir, env=env,
                                       capture_output=True, text=True,
                                       timeout=120)
            except (OSError, subprocess.SubprocessError) as error:
                logger.debug(f"GH #1039 rule probe failed for "
                             f"{self.name}/{method_name}: {error!r}")
                return None     # no answer; the caller fails safe (True)
        if probe.returncode == 0:
            return True
        if _make_target_is_missing(probe.stderr, target):
            return absent("no Make rule for $(VAR_DIR)/"
                          f"{method_name}.parquet")
        return True

    def _make_wave_inputs(self, method_name: str):
        """Declared logical contributions and their physical output paths.

        Reuse Wave's YAML/script distinction and folder map (GH1288 repair
        ledger §2–§4). A shared script folder is ONE input; its logical wave
        list is declaration evidence, independent of the output's t values.
        """
        inputs = {}
        for w in self.waves:
            wave = self[w]
            if method_name not in wave.data_scheme:
                continue
            yaml_path = bool(wave.resources.get(method_name))
            folder = str(w) if yaml_path else wave.wave_folder
            relative = Path(self.name) / folder / '_' / f'{method_name}.parquet'
            entry = inputs.setdefault(relative, ([], yaml_path))
            entry[0].append(w)
        return inputs

    @build_transform()  # dispatched by isolated child command; keep its code fingerprinted
    def _materialize_make_yaml(self, method_name: str, waves: list[str]) -> None:
        """Isolated child's YAML inputs: actual getters and sanctioned writer.

        No alternate extraction/aggregation implementation. Write the getter's
        actual result, including a successful zero-row result, because the
        ordinary wave cache writer deliberately skips empty frames.
        """
        for w in waves:
            wave = self[w]
            frame, origin = getattr(wave, method_name)(_with_origin=True)
            if (not wave.resources.get(method_name)
                    or origin not in ('memory', 'parquet', 'materialized')
                    or not isinstance(frame, pd.DataFrame)):
                raise RuntimeError(f'{self.name}/{method_name}/{w}: '
                                   'no completed YAML contribution for Make')
            path = data_root(self.name) / str(w) / '_' / f'{method_name}.parquet'
            if not path.exists():
                path.parent.mkdir(parents=True, exist_ok=True)
                to_parquet(frame, path, absolute_path=True,
                           cache_hash=wave._input_hash(method_name),
                           grain_audit=_wave_grain_audit(self.name, method_name, w),
                           datetime_audit=wave_datetime_audit(self.name, method_name, w),
                           build_drops=_wave_build_drops(self.name, method_name, w))

    @build_transform()  # child dispatch is explicit, so fingerprint its policy too
    def _materialize_make_other(self, method_name: str, wave_inputs=(), *,
                                country_input=True):
        """Child-only dispatch to an Other table's existing authoritative API.

        Retain genuine materialize:make country builders and their transforms;
        otherwise the normal default loader writes its verified country cache.
        The environment belongs to this isolated child, never the parent.
        """
        entry = self._materialization_entry(method_name)
        backend = entry.get('materialize')
        native = (isinstance(backend, str) and backend.lower() == 'make'
                  and self._has_country_builder(method_name))
        os.environ['LSMS_BUILD_BACKEND'] = 'make' if native else 'dvc'
        if wave_inputs:
            # A native country transaction promotes ONLY its country output;
            # its temporary waves do not become this caller's wave inputs.
            # Prepare explicitly referenced physical waves with the SAME
            # runner instead of assuming a country build left companions.
            self._aggregate_wave_data(method_name=method_name,
                                      _make_wave_inputs_only=wave_inputs)
        if country_input:
            return self._aggregate_wave_data(method_name=method_name)

    def _make_other_references(self, method_name: str):
        """Literal managed prerequisites, using the existing source scanner.

        Raw/reviewed inputs are not managed outputs. Computed paths are NOT
        guessed: an unknown missing prerequisite retains its native failure.
        """
        declared = {}
        registry = (self.resources or {}).get('Data Scheme') or {}
        for table in registry:
            if table == method_name or table in JSON_CACHE_METHODS:
                continue
            declared[Path(self.name) / 'var' / f'{table}.parquet'] = table
            for relative in self._make_wave_inputs(table):
                declared[relative] = table
        scripts = {self.file_path / '_' / f'{method_name}.py'}
        scripts.update(self[w].file_path / '_' / f'{method_name}.py' for w in self.waves)
        found = {}
        for script in sorted(scripts):
            for ref in scan_script_data_refs(script):
                if not ref.lower().endswith('.parquet'):
                    continue
                path = Path(os.path.normpath(script.parent / ref))
                if path.with_name(path.name + '.dvc').is_file():
                    continue  # declared raw/DVC provenance, not an Other cache
                for base in (self.file_path, data_root(self.name)):
                    try:
                        relative = Path(self.name) / path.relative_to(base)
                    except ValueError:
                        continue
                    if relative in declared:
                        found[relative] = declared[relative]
        return found

    def _make_declared_inputs(self, method_name: str, *, _with_sources=False,
                              _extra_tables=()):
        """Existing fingerprints for the finite declared/literal input closure.

        Other source sidecars and country-only raw literals need not occur in
        the selected table hash. Keep their existing source_fingerprint/hash
        values alongside it, rather than certifying stale warm reuse (§4).
        """
        registry = (self.resources or {}).get('Data Scheme') or {}
        extra = set(_extra_tables)
        if not extra <= set(registry) - JSON_CACHE_METHODS:
            raise RuntimeError(f'{self.name}/{method_name}: unknown managed Make input record')
        tables = {method_name, *extra}
        pending = list(tables)
        while pending:
            for table in self._make_other_references(pending.pop()).values():
                if table not in tables:
                    tables.add(table)
                    pending.append(table)
        hashes = {table: self._table_cache_hash(table, self.waves)
                  for table in sorted(tables - {method_name})}
        if any(value is None for value in hashes.values()):
            raise RuntimeError(f'{self.name}/{method_name}: unverifiable Other Make inputs')
        sources, all_sources, covered_sources = {}, set(), set()
        managed = {relative for table in tables for relative in self._make_wave_inputs(table)}
        managed.update(Path(self.name) / 'var' / f'{table}.parquet' for table in tables)
        for table in sorted(tables):
            refs = set()
            scripts = {self.file_path / '_' / f'{table}.py'}
            for w in self.waves:
                wave = self[w]
                block = wave.resources.get(table)
                if block:
                    refs.update(Path(os.path.normpath(wave.file_path / 'Data' / ref))
                                for ref in _collect_file_paths_from_block(block))
                # Exactly the source paths already folded by Wave._input_hash.
                # They need no second proof to reuse a valid default cache.
                hashed_refs = (_collect_file_paths_from_block(block) if block else
                               scan_script_data_refs(wave.file_path / '_' / f'{table}.py'))
                covered_sources.update(
                    Path(os.path.normpath(wave.file_path / 'Data' / ref)) for ref in hashed_refs)
                scripts.add(wave.file_path / '_' / f'{table}.py')
            for script in scripts:
                refs.update(Path(os.path.normpath(script.parent / ref))
                            for ref in scan_script_data_refs(script))
            for path in refs:
                is_managed = False
                for base in (self.file_path, data_root(self.name)):
                    try:
                        is_managed |= Path(self.name) / path.relative_to(base) in managed
                    except ValueError:
                        pass
                if not is_managed or path.with_name(path.name + '.dvc').is_file():
                    all_sources.add(path)
        for path in all_sources - covered_sources:
            sources[str(path)] = source_fingerprint(path)
        manifest = {'tables': hashes, 'sources': sources}
        return (manifest, all_sources) if _with_sources else manifest

    @contextmanager
    def _make_build_root(self, method_name: str, *, _fresh_selected_waves=False,
                         _answer_only=False):
        """Private output transaction for a direct country Make builder.

        Only current DECLARED managed inputs or authenticated raw/DVC inputs
        are copied. Selected country output is absent; unproven selected wave
        caches are absent. Thus neither Make's
        mtime/no-rule success nor a no-output producer can borrow old bytes.
        Other VAR/wave files and grouped-rule companions remain available in
        the live root and are never overwritten by this transaction (§4).

        This is bounded by the existing declared-input hash: arbitrary dynamic
        or arbitrary outside-root dependencies are not certified. An unknown
        computed prerequisite is an availability boundary, not proved stale;
        ordinary discoverable Other producers are tried privately. A reviewed
        answer-only compiler borrows no managed inputs and cannot promote a
        result. Its current live output is not an input or a condition.
        """
        from .local_tools import _dvc_cache_path

        live = data_root()
        expected = self._table_cache_hash(method_name, self.waves)
        declared_inputs, source_paths = self._make_declared_inputs(method_name, _with_sources=True)
        others = self._make_other_references(method_name)
        if _answer_only and others:
            raise RuntimeError(f'{self.name}/{method_name}: unexpected managed input '
                               'for the reviewed private answer')
        contributing = {method_name, *others.values()}
        if expected is None:
            raise RuntimeError(f'{self.name}/{method_name}: cannot establish '
                               'declared Make inputs; refusing unverified output')
        selected = Path(self.name) / 'var' / f'{method_name}.parquet'
        originals = {}
        input_hashes = []
        copied_tables = set()
        for _, (logical, _) in self._make_wave_inputs(method_name).items():
            if any(self[w]._input_hash(method_name) is None for w in logical):
                raise RuntimeError(f'{self.name}/{method_name}: unverifiable '
                                   f'declared Make wave input {logical}')

        def signature(path):
            if (path.is_symlink()
                    or not path.resolve().is_relative_to(live.resolve())):
                raise RuntimeError(f'{self.name}/{method_name}: unsafe linked Make input {path}')
            if not path.exists():
                return None
            value = cached_file_hash(path)
            if value is None:
                raise RuntimeError(f'{self.name}/{method_name}: cannot snapshot '
                                   f'Make input {path}')
            return value

        if not _answer_only:
            originals[live / selected] = signature(live / selected)

        def verify():
            if self._table_cache_hash(method_name, self.waves) != expected:
                raise RuntimeError(f'{self.name}/{method_name}: declared inputs '
                                   'changed during Make build; refusing promotion')
            if self._make_declared_inputs(method_name, _extra_tables=copied_tables) != declared_inputs:
                raise RuntimeError(f'{self.name}/{method_name}: declared prerequisite '
                                   'sources changed during Make build; refusing promotion')
            for path, before in originals.items():
                if signature(path) != before:
                    raise RuntimeError(f'{self.name}/{method_name}: live input '
                                       f'changed during Make build: {path}')
            for current_hash, before in input_hashes:
                if current_hash() != before:
                    raise RuntimeError(f'{self.name}/{method_name}: contributing '
                                       'prerequisite inputs changed during Make build')

        # Same filesystem as the final output: selected-only os.replace is
        # atomic. This creates no symlink/hardlink into any live cache tier.
        live.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix='.lsms_make_', dir=live) as tmp:
            root = Path(tmp)

            def copy_input(path, relative=None):
                before = signature(path)
                destination = root / (path.relative_to(live) if relative is None else relative)
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(path, destination)
                # The destination is inside the private root, itself under
                # live, but never a link to a live prerequisite.
                if signature(destination) != before or signature(path) != before:
                    raise RuntimeError(f'{self.name}/{method_name}: Make input '
                                       f'changed while copying: {path}')
                originals[path] = before

            # Use the registry and each Wave's declared path, not Make text or
            # a speculative dependency graph. Unused current copies are safe;
            # no unverified cached parquet is offered to any producer.
            managed_tables = (() if _answer_only else
                              ((self.resources or {}).get('Data Scheme') or {}))
            # A native Make recipe can itself walk the household IDs.
            # Give it the same private JSON inputs as the parent. Verify
            # even an absent override so creation during a build is caught.
            if "panel_ids" in managed_tables:
                for name in sorted(JSON_CACHE_METHODS):
                    companion = live / self.name / "_" / f"{name}.json"
                    if signature(companion) is None:
                        originals[companion] = None
                    else:
                        copy_input(companion)
            for table in managed_tables:
                if table in JSON_CACHE_METHODS:
                    continue
                country_path = live / self.name / 'var' / f'{table}.parquet'
                if country_path != live / selected and country_path.is_file():
                    table_hash = self._table_cache_hash(table, self.waves)
                    coverage = self._cache_covers_waves(country_path, self.waves, 'fresh')
                    if (table_hash is not None
                            and cache_freshness(country_path, table_hash) == 'fresh'
                            and coverage is not None
                            and set(map(str, coverage)) >= set(map(str, self.waves))):
                        try:
                            table_inputs = self._make_declared_inputs(table)
                        except RuntimeError:
                            table_inputs = None   # unproven; do not copy it
                        record, present = read_parquet_make_inputs(country_path, _with_presence=True)
                        proof_ok = (table_inputs is not None and
                                    (record == table_inputs if present else
                                     table_inputs == {'tables': {}, 'sources': {}}))
                        reusable = False
                        if proof_ok and table in contributing:
                            reused, _, _ = self._read_l2_country_cache(
                                table, country_path, self.waves,
                                _recover_unreadable=False, _borrowed_input=True)
                            reusable = reused is not None
                        elif proof_ok:
                            # Dynamic Make dependencies may use a complete,
                            # verified copy. Do not replay unrelated audits or
                            # probe unrelated dropped sources just to seed it.
                            reusable = not read_parquet_build_drops(country_path)
                        if reusable:
                            copy_input(country_path)
                            copied_tables.add(table)
                            input_hashes.append((
                                lambda table=table: self._table_cache_hash(table, self.waves),
                                table_hash))
                if _fresh_selected_waves and table == method_name:
                    continue  # Reviewed MONTH preparation needs original Wave producers.
                for relative, (logical, yaml_path) in self._make_wave_inputs(table).items():
                    path = live / relative
                    if (path.is_file()
                            and all(self[w]._input_hash(table) is not None
                                    and cache_freshness(path, self[w]._input_hash(table)) == 'fresh'
                                    for w in logical)):
                        if yaml_path:
                            if table in contributing:
                                # Input preparation is not an API serve. Grade
                                # drops with the existing gate policy here;
                                # replay only the selected served waves later.
                                verdict, _ = _degraded_cache_verdict(
                                    read_parquet_build_drops(path),
                                    (self.name, table, logical[0]))
                                if _no_cache() or verdict == 'rebuild':
                                    continue
                            elif read_parquet_build_drops(path):
                                continue
                        copy_input(path)
                        if table != method_name:
                            copied_tables.add(table)
                        for w in logical:
                            input_hashes.append((
                                lambda w=w, table=table: self[w]._input_hash(table),
                                self[w]._input_hash(table)))

            # Include every offered managed input, even when a computed Make
            # dependency (rather than a literal script ref) might consume it.
            # Warm reuse must revalidate these source hashes too.
            if not _answer_only:
                declared_inputs, source_paths = self._make_declared_inputs(
                    method_name, _extra_tables=copied_tables, _with_sources=True)

            # Preserve offline access to ALREADY available declared source
            # blobs without sharing a writable L1. The existing resolver owns
            # sidecar parsing and both cache layouts. No download or new
            # acquisition override is introduced here.
            for ref in source_paths:
                blob = _dvc_cache_path(ref)
                if blob is not None:
                    try:
                        blob.relative_to(live / 'dvc-cache')
                    except ValueError:
                        raise RuntimeError(f'{self.name}/{method_name}: L1 lookup '
                                           f'is outside the active data root: {blob}')
                    copy_input(blob)
                    # A declared raw parquet may have the same spelling as a
                    # managed path. Its sidecar, not a harmonized-cache hash,
                    # establishes provenance. Supply the authenticated blob at
                    # the private redirected path without stamping it as L2.
                    if ref.suffix.lower() == '.parquet':
                        try:
                            relative = Path(self.name) / ref.relative_to(self.file_path)
                        except ValueError:
                            pass
                        else:
                            copy_input(blob, relative)
                elif ref.is_relative_to(live) and ref.is_file():
                    # Explicit raw sources already in data_root are eligible
                    # too. Unknown computed/unregistered cache paths are NOT
                    # discovered by this loop or silently copied wholesale.
                    copy_input(ref)
            for table in set(others.values()):
                table_hash = self._table_cache_hash(table, self.waves)
                if table_hash is None:
                    raise RuntimeError(f'{self.name}/{method_name}: cannot verify '
                                       f'declared Other prerequisite {table}')
                input_hashes.append((
                    lambda table=table: self._table_cache_hash(table, self.waves), table_hash))
            verify()
            yield root, expected, verify, others, declared_inputs

    def _owned_wave_contract(self, method_name):
        """Recognize only explicitly reviewed independent Make/producer pairs."""
        resources = self.resources
        records = resources.get('Independent Wave Leaves') if isinstance(resources, dict) else None
        entry = records.get(method_name) if isinstance(records, dict) else None
        if (not isinstance(entry, dict) or _no_cache()
                or sys.platform != 'linux' or hasattr(Wave, method_name)
                or any(os.getenv(k) for k in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS'))):
            return None
        digest, scripts = entry.get('make'), entry.get('scripts')
        if (not isinstance(digest, str) or not isinstance(scripts, dict) or not scripts
                or _wave_leaf_make_digest(self.file_path / '_' / 'Makefile') != digest):
            return None
        env = _script_subprocess_env()
        path = env.get('PATH')
        python = shutil.which('python', path=path)
        make = shutil.which('make', path=path)
        if not make or not python or Path(python).resolve() != Path(sys.executable).resolve():
            return None
        # A slow first exec on a shared filesystem need not disqualify a
        # reviewed producer (GH #1957). Still require a verified GNU Make.
        for timeout in (5, 15):
            try:
                version = subprocess.run([make, '--version'], env=env,
                                         capture_output=True, timeout=timeout)
                break
            except subprocess.TimeoutExpired:
                continue
            except (OSError, subprocess.SubprocessError):
                return None
        else:
            warnings.warn(
                f"{self.name}/{method_name} make --version timed out twice. "
                "Using the regular build path because GNU Make could not be verified.",
                RuntimeWarning, stacklevel=2)
            return None
        if (version.returncode or not isinstance(version.stdout, bytes)
                or not version.stdout.startswith(b'GNU Make ')):
            return None
        return digest, scripts

    def _owned_tanzania_upd_absences(self, method_name, waves):
        """Verify only the reviewed script-only UPD group's lack of a producer."""
        if (type(self) is not Country or self.name != 'Tanzania'
                or method_name not in ('crop_production', 'livestock', 'plot_inputs',
                                       'plot_labor', 'plot_features')):
            return frozenset()
        folder = '2008-15'
        expected = ['2008-09', '2010-11', '2012-13', '2014-15']
        modern = {'2019-20', '2020-21'}
        try:
            config_root = self.file_path / '_'
            registry = config_root / 'data_scheme.yml'
            if config_root.is_symlink() or registry.is_symlink():
                return frozenset()
            with registry.open(encoding='utf-8') as source:
                resources = load_yaml(source)
            # The opened generation hashes current registry bytes, whereas
            # the Country and logical Wave can retain an older decoded scheme.
            if resources != self.resources:
                return frozenset()
            enrolled = resources['Independent Wave Leaves'][method_name]
            logical = resources['Logical Table Waves']
            if (enrolled.get('absent_alias_groups') != {folder: expected}
                    or _wave_leaf_make_digest(config_root / 'Makefile') != enrolled['make']
                    or set(enrolled['scripts']) != modern
                    or not isinstance(logical, dict) or method_name in logical
                    or set(self.waves) != set(expected) | modern
                    or _logical_folder_visits(self, folder) != set(expected)
                    or any(self.wave_folder_map.get(wave, wave) != wave for wave in modern)):
                return frozenset()
            selected = frozenset(expected).intersection(waves)
            if not selected:
                return selected
            root = self.file_path / folder
            config = root / '_'
            # Logical table filtering is not physical absence. Even an
            # unrelated new YAML file is outside this stock script-only proof.
            if (self.file_path.is_symlink() or root.is_symlink()
                    or not config.is_dir() or config.is_symlink()):
                return frozenset()
            for name in ('data_info.yml', f'{method_name}.py'):
                try:
                    (config / name).lstat()
                except FileNotFoundError:
                    continue
                return frozenset()
            stages = _read_materialize_stage_map(str(self.file_path.parent))
            # A stage assigned to an unrequested sibling can still own the
            # shared physical leaf. It cannot certify the group's absence.
            if any((self.name, target, method_name) in stages
                   for target in {None, folder, *expected, *waves}):
                return frozenset()
            return selected
        except (AttributeError, KeyError, OSError, RuntimeError, TypeError, ValueError, yaml.YAMLError):
            return frozenset()  # uncertain physical or stage ownership is not proof

    def _owned_mixed_wave_absences(self, method_name, waves):
        """Verify the reviewed physical absences, not an absent result row."""
        if self.name == 'Tanzania':
            return self._owned_tanzania_upd_absences(method_name, waves)
        if (type(self) is not Country or (self.name, method_name) != ('Niger', 'plot_features')
                or _no_cache() or os.getenv('LSMS_BUILD_BACKEND', 'dvc').lower() != 'dvc'
                or any(os.getenv(k) for k in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS'))):
            return frozenset()
        old, modern = ('2011-12', '2014-15'), {'2018-19', '2021-22'}
        selected = frozenset(old).intersection(waves)
        if not selected or modern.isdisjoint(waves):
            return frozenset()  # Never change the old-only compiler or positive-only route.
        all_visits = set(old) | modern
        try:
            config_root = self.file_path / '_'
            registry = config_root / 'data_scheme.yml'
            if self.file_path.is_symlink() or config_root.is_symlink() or registry.is_symlink():
                return frozenset()
            with registry.open(encoding='utf-8') as source:
                resources = load_yaml(source)
            entry = resources['Independent Wave Leaves'][method_name]
            logical = resources.get('Logical Table Waves', {})
            if (resources != self.resources or entry.get('absent_physical_waves') != list(old)
                    or set(entry['scripts']) != modern
                    or _wave_leaf_make_digest(config_root / 'Makefile') != entry['make']
                    or not isinstance(logical, dict) or method_name in logical
                    or set(self.waves) != all_visits
                    or any(self.wave_folder_map.get(wave, wave) != wave for wave in all_visits)):
                return frozenset()
            # The ECVMA folders have YAML for other tables. A fresh lookup of
            # their own recipes can prove plot absence, not a logical mask.
            for visit in old:
                path = self.file_path / visit
                config = path / '_'
                recipe = config / 'data_info.yml'
                if (path.is_symlink() or config.is_symlink() or not recipe.is_file()
                        or recipe.is_symlink()):
                    return frozenset()
                with recipe.open(encoding='utf-8') as source:
                    binding = load_yaml(source)
                if (not isinstance(binding, dict) or binding.get('Country') != self.name
                        or binding.get('Wave') != visit or method_name in binding):
                    return frozenset()
                try:
                    (config / f'{method_name}.py').lstat()
                except FileNotFoundError:
                    continue
                return frozenset()
            # Stage declarations are not necessarily part of this generation's
            # hash, and a held Country may have memoized an empty inventory.
            stages = _read_materialize_stage_map(str(self.file_path.parent))
            if any((self.name, target, method_name) in stages
                   for target in {None, *all_visits}):
                return frozenset()
            return selected
        except (AttributeError, KeyError, OSError, RuntimeError, TypeError, ValueError, yaml.YAMLError):
            return frozenset()

    def _owns_tanzania_old_crop_answer(self, method_name, scope):
        """Only this pinned legacy graph may answer without a live crop write."""
        if ((self.name, method_name) != ('Tanzania', 'crop_production')
                or scope is None or scope.country is not self or scope.table != method_name
                or os.getenv('MAKEOVERRIDES')
                or not self._owned_tanzania_upd_absences(method_name, self.waves)):
            return False
        relative = f'{method_name}.py'
        config = self.file_path / '_'
        script = config / relative
        modern = ('2019-20', '2020-21')
        try:
            digest = self.resources['Independent Wave Leaves'][method_name]['old_answer_compiler']
            if (config.is_symlink() or script.is_symlink()
                    or hashlib.sha256(script.read_bytes()).hexdigest() != digest):
                return False
            expected_inputs = {
                Path(self.name) / wave / '_' / f'{method_name}.parquet': ([wave], False)
                for wave in modern}
            if self._make_wave_inputs(method_name) != expected_inputs:
                return False
            for w in modern:
                wave = self[w]
                if (method_name in wave.resources
                        or not scope.admits(wave, method_name, wave.file_path / '_' / relative)):
                    return False

            # The reviewed Makefile runs find over ../2*-*, not over
            # registered Waves. Require its actual physical graph too.
            roots = tuple(self.file_path.glob('2*-*'))
            if not {'2008-15', *modern} <= {root.name for root in roots}:
                return False
            expected = {self.file_path / w / '_' / relative for w in modern}
            found = set()

            def unreadable(error):
                raise error

            for root in roots:
                # The Makefile expands the ls result into unquoted find
                # arguments. Only verify names passed literally by that graph.
                if (root.is_symlink() or not root.is_dir()
                        or not re.fullmatch(r'2[A-Za-z0-9_.-]*-[A-Za-z0-9_.-]+', root.name)):
                    return False
                for directory, dirs, files in os.walk(root, onerror=unreadable):
                    if relative in dirs or relative in files:
                        path = Path(directory) / relative
                        if path not in expected or path.is_symlink() or not path.is_file():
                            return False
                        found.add(path)
            return found == expected
        except (AttributeError, KeyError, OSError, TypeError, ValueError, yaml.YAMLError):
            return False

    def _niger_ecvma_plot_features_answer(self, selected, method_name, currency):
        """Answer a request for Niger's ECVMA visits only, with no rows (GH #1944).

        2011-12 and 2014-15 have no ``plot_features`` producer: no wave script
        and no YAML block. The country compiler skips them and reads the two
        EHCVM Wave outputs, so a cold old-only request ran it against outputs
        nothing had built and raised ``CalledProcessError``; a warm root
        answered 0 rows from the all-waves parquet. The proof is the reviewed
        physical-absence check of the mixed route, asked of every registered
        visit as Tanzania's old-crop answer asks its own. Every requested
        visit must be one it certifies; any other request, a failed proof
        (changed registry, script, YAML, stage, Makefile, backend, no-cache or
        Make flags) and ``assume_cache_fresh`` keep the ordinary route.

        Deliberately OUTSIDE the fingerprinted orchestrator, like
        :meth:`_serve_with_proven_empty_visits`: it decides only whether a
        request is answered with the declared empty frame, which is written nowhere
        and stamps no coverage, so it determines no cached byte.
        """
        old = frozenset(('2011-12', '2014-15'))
        # Both tests are SUBSET tests, never intersections: every requested
        # visit must be an ECVMA visit, and every one must be certified by the
        # proof (a proof of one visit does not answer a request for both).
        if ((self.name, method_name) != ('Niger', 'plot_features') or not selected
                or not set(map(str, selected)) <= old or self.assume_cache_fresh):
            return None
        if not set(map(str, selected)) <= self._owned_mixed_wave_absences(method_name, self.waves):
            return None
        # The proof certifies the absent visits' producers, not what the
        # country compiler reads.  Pin the reviewed compiler, which reads only
        # the declared EHCVM Wave outputs, so a changed one keeps the ordinary
        # route.  A literal here moves no hash: this function is outside every
        # build closure (_build_registry._EXCLUDED_CALLABLES).
        compiler = self.file_path / '_' / f'{method_name}.py'
        try:
            if (compiler.is_symlink() or hashlib.sha256(compiler.read_bytes()).hexdigest()
                    != '35e33085837201c3dc965ad0ec02b245002cd270f080f33a4de7f29a3fd200f8'):
                return None
        except OSError:
            return None
        scheme = self._materialization_entry(method_name)
        # Give the empty its served v level, so finalization need not open
        # every Sample visit for a zero-row join.
        served_scheme = {**scheme, 'index': '(t, v, i, plot_id)'}
        empty = _empty_declared_frame(served_scheme)
        empty.index = empty.index.set_levels(pd.Index([], dtype=pd.StringDtype()), level='v')
        return self._finalize_result(empty, served_scheme, method_name, currency=currency)

    def _serve_with_proven_empty_visits(self, waves, method_name: str,
                                        currency: str | None = None):
        """Answer a table request; a wholly proven-empty one needs no builder (GH #1829).

        Ruling option B (@ligon 2026-12-01), strict form (same day): only a
        request EVERY one of whose visits proves empty takes the new answer.
        A visit proves empty when its OWN wave script ran in this request,
        wrote an output this invocation owns (the GH #1748 handoff), and the
        visit's ``grab_data`` slice of that output is a valid zero-row frame.
        Such a request is answered with that typed empty and never reaches the
        ordinary builder, whose per-wave legacy fallback would otherwise ask
        the country Make rule to build every folder (Nigeria ``housing``:
        ``$(VAR_DIR)/housing.parquet``).

        - Only logical visits sharing a physical folder qualify, and only when
          the existing country cache would serve none of the request
          (:meth:`_proven_visit_candidates`), so a covered warm request runs
          nothing new.  Only the default ``dvc`` backend and strict subsets:
          explicit ``make``, JSON tables and full requests keep their routes.
        - A DVC stage configured for a requested visit takes precedence.
        - A proven empty is an ANSWER, never a cache: it carries the
          ``_CONSTRUCTED_EMPTY_ATTR`` marker, is written nowhere and is not
          stamped into any coverage manifest.  It is not a fielding verdict.
        - Any other request -- positive, mixed, or one whose proof is refused
          -- takes the unchanged ``_aggregate_wave_data`` route, including its
          #891 union and coverage stamp.  It reads the bytes the proof already
          produced (:func:`_handed_wave_output`) instead of running the wave
          script again, so a cold positive or mixed request runs it once.
        - A failed producer raises its original error before any builder runs.

        Deliberately OUTSIDE the fingerprinted orchestrator: it decides only
        whether the request is answered as proven empty, and that answer
        reuses the builder's own slice, index normalisation and finalizer, so
        it determines no cached byte.
        """
        selected = None if waves is None else (waves if isinstance(waves, list) else list(waves))
        # Default Country is the report consumer. #891's ordinary cold
        # union can load additional logical waves without asking to serve them.
        backend = os.getenv("LSMS_BUILD_BACKEND", "dvc").lower()
        if backend == "dvc":
            absent = self._niger_ecvma_plot_features_answer(selected, method_name, currency)
            if absent is not None:
                return absent
        eth_month = (self.name, method_name) == ("Ethiopia", "crop_production")
        if eth_month and _date_strict():
            if backend not in {"dvc", "make"}:
                raise DatetimeParseError(
                    "Ethiopia/crop_production: strict MONTH receipts require ordinary Country or reviewed Make.")
            # The rebuild union can include an unselected visit. A configured
            # stage or an aliased/non-script producer is not a Wave owner.
            for w in self.waves:
                owner = self[w]
                script = owner.file_path / "_" / "crop_production.py"
                if (owner.wave_folder != w or not _datetime_parse._date_receipt_columns(
                            self.name, method_name, w)
                        or not script.is_file() or script.is_symlink()
                        or owner.resources.get(method_name)
                        or self._resolve_materialize_stages(method_name, [w])):
                    raise DatetimeParseError(
                        f"Ethiopia/crop_production/{w}: strict MONTH needs the declared "
                        "physical Wave producer.")
        malawi_month_wave = _MALAWI_CROP_MONTH[2]
        if (_malawi_ordinary_crop_month(self.name, method_name)
                and malawi_month_wave in (self.waves if selected is None else selected)
                and not _malawi_crop_month_owner(self[malawi_month_wave])):
            raise DatetimeParseError(
                "Malawi/crop_production/2016-17: strict MONTH needs the physical Wave, not a stage.")
        scoped_date = backend == "dvc" and (
            method_name == "interview_date" or eth_month
            or _datetime_parse._has_internal_yaml_date(self.name, method_name)
            or (self.name in {"Malawi", "Mali", "Niger"} and method_name == "crop_production"))
        if (method_name == "interview_date" and self.name == "Tanzania"
                and backend == "make" and _datetime_parse._date_strict()):
            # This is the #1039 Wave-only Make route, not the Country
            # Make transaction with its expanded private preparation.
            # Reuse the same Wave report consumer without adding L2-country.
            requested = self.waves if selected is None else selected
            shared = [w for w in requested if self.wave_folder_map.get(w, w) == "2008-15"]
            scoped_date = (bool(shared)
                           and (self.file_path / "2008-15/_/interview_date.py").is_file()
                           and not any(self[w].resources.get(method_name) for w in shared)
                           and not self._has_country_builder(method_name))
        if method_name == 'shocks':
            from .shock_events import _shock_date_consumer
            consumer = _shock_date_consumer(self.name, self.waves if selected is None else selected)
        elif scoped_date:
            consumer = _strict_date_consumer(self.name, method_name,
                                             self.waves if selected is None else selected,
                                             self.wave_folder_map)
        else:
            consumer = nullcontext()
        with consumer:
            candidates = self._proven_visit_candidates(method_name, selected)
            if not candidates:
                return self._aggregate_wave_data(selected, method_name, currency=currency)
            outputs: dict = {}
            scope = None
            contract = self._owned_wave_contract(method_name)
            if contract:
                opened = self._table_cache_hash(method_name, selected)
                if opened is not None:
                    scope = _OwnedWaveScope(self, method_name, opened, *contract, {})
            token = _PROVEN_WAVE_OUTPUTS.set(outputs)
            owned_token = _OWNED_WAVE_SCOPE.set(scope)
            try:
                with ExitStack() as held:
                    try:
                        proven = self._prove_empty_visits(method_name, candidates, outputs, held)
                    except Exception as error:
                        # As the ordinary build does, record the failure and raise
                        # it unchanged: a failed producer is never absence (#1590).
                        _log_issue(self.name, method_name, selected, error)
                        raise
                    if all(w in proven for w in candidates):
                        return self._finish_proven_empty(method_name, selected, proven, currency)
                    return self._aggregate_wave_data(selected, method_name, currency=currency)
            finally:
                _OWNED_WAVE_SCOPE.reset(owned_token)
                _PROVEN_WAVE_OUTPUTS.reset(token)

    def _proven_visit_candidates(self, method_name: str, waves) -> list[str]:
        """The requested visits, if a GH #1829 proof may answer them all; else [].

        Empty unless this is a default-backend request for a strict subset of
        known waves of a declared DataFrame table whose wave getter is plain
        ``grab_data``, and EVERY requested visit qualifies: it is a LOGICAL
        visit -- one of several waves mapped onto one physical folder
        (``wave_folder_map``: Nigeria's PP/PH quarters, Tanzania's ``2008-15``
        rounds, GhanaAHIES's quarters), the class whose folder script can
        write rows for a sibling visit only (#1281) -- whose wave declares the
        table by a ``_/<table>.py`` script (no YAML resource) that
        ``grab_data`` could run (:meth:`_wave_target_has_rule`), with no DVC
        stage configured for it, and the country cache would serve none of
        them.  Single-visit folders keep the ordinary route until their own
        producer evidence exists (#1824 acceptance).
        """
        if (waves is None or method_name in JSON_CACHE_METHODS
                or os.getenv('LSMS_BUILD_BACKEND', 'dvc').lower() != 'dvc'
                or method_name not in self.data_scheme
                or hasattr(Wave, method_name)
                or not self._materialization_entry(method_name)):
            return []
        requested = list(dict.fromkeys(waves))
        if not requested or not {str(w) for w in requested} < {str(w) for w in self.waves}:
            return []  # unknown labels keep the ordinary KeyError
        # A pure path probe first, as _is_script_path does: no Wave objects
        # and no cache hash unless every requested visit is a scripted
        # logical visit.
        visits: dict[str, int] = {}
        for w in self.waves:
            folder = self.wave_folder_map.get(w, w)
            visits[folder] = visits.get(folder, 0) + 1
        if not all(visits.get(self.wave_folder_map.get(w, w), 0) > 1
                   and (self.file_path / self.wave_folder_map.get(w, w) / '_'
                        / f'{method_name}.py').is_file() for w in requested):
            return []
        # The ordinary path validates declared cache dependencies before any
        # cold producer runs (_read_assumed_fresh_cache); keep that order.
        _ = self._country_cache_dependencies
        if {str(w) for w in requested} & self._servable_cached_waves(method_name, requested):
            return []  # the ordinary read (or its #891 union) owns this request
        runnable: dict[str, bool] = {}
        for w in requested:
            wave = self[w]
            if method_name not in wave.data_scheme or wave.resources.get(method_name):
                return []  # undeclared, or grab_data's YAML route
            try:
                if self._resolve_materialize_stages(method_name, [w]):
                    return []  # a configured stage outranks the folder proof
            except Exception:
                return []  # stage wiring not established: keep the ordinary route
            folder = wave.wave_folder
            if folder not in runnable:
                runnable[folder] = self._wave_target_has_rule(folder, method_name)
            if not runnable[folder]:
                return []
        return requested

    def _wave_target_has_rule(self, folder: str, method_name: str) -> bool:
        """Would ``grab_data``'s own build of this wave target run (GH #1829)?

        ``grab_data`` builds a script-path wave through the country Makefile
        (:func:`_build_wave_script_target`).  The proof's direct run of the
        wave script is that build only where the rule exists (all wave rules
        run the script, GH #968) or ``make`` is absent (``grab_data`` then
        runs the script directly too).  Otherwise the ordinary route, and its
        failure, are kept.  The dry run is the ``_probe_country_builder``
        probe; any doubt answers False.
        """
        country_dir = self.file_path / '_'
        if not (country_dir / 'Makefile').exists():
            return False
        env = _script_subprocess_env()
        if not shutil.which('make', path=env.get('PATH')):
            return True
        env.update(LC_ALL='C', LANGUAGE='C')
        try:
            probe = subprocess.run(['make', '-n', '-s', f'../{folder}/_/{method_name}.parquet'],
                                   cwd=country_dir, env=env, capture_output=True,
                                   text=True, timeout=120)
        except (OSError, subprocess.SubprocessError):
            return False
        return probe.returncode == 0

    def _servable_cached_waves(self, method_name: str, waves) -> set[str]:
        """Waves the existing country cache would serve *waves* from (GH #1829).

        The country gate's own primitives in their footer-only form
        (``cache_freshness``, :meth:`_cache_covers_waves`; the #891 manifest
        for ``assume_cache_fresh``), so a covered warm request is left to the
        ordinary read and no producer runs.  A cache the full gate then
        rejects (a GH #675 heal or an unreadable body) keeps the ordinary
        rebuild route, as before.
        """
        cache_path = data_root(self.name) / 'var' / f'{method_name}.parquet'
        if not cache_path.exists():
            return set()
        if getattr(self, 'assume_cache_fresh', False):
            # _read_assumed_fresh_cache serves by the manifest alone.  With no
            # manifest it serves only a whole-country request and leaves a
            # subset to the ordinary gate below, whose #891 legacy rule still
            # serves a hash-fresh cache (reviewer probe fresh_no_manifest).
            covered = read_parquet_cache_waves(cache_path)
            if covered is not None:
                return set(map(str, covered))
        if _no_cache():
            return set()
        freshness = cache_freshness(cache_path, self._table_cache_hash(method_name, waves))
        if freshness in ('stale', 'legacy'):  # legacy is stale at this tier (GH #809)
            return set()
        return set(map(str, self._cache_covers_waves(cache_path, waves, freshness) or ()))

    def _prove_empty_visits(self, method_name: str, candidates: list[str],
                            outputs: dict, held: ExitStack) -> dict[str, pd.DataFrame]:
        """Run each candidate folder's wave script once; return proven empties.

        The producer proof (ruling D1a "P"): the script exits zero and its
        managed output reaches this invocation's private copy (the GH #1748
        ``_WAVE_RESULT`` handoff; a no-output exit, a pre-existing file, a
        later atomic replacement of the pathname or a write followed by
        failure is no proof); every row belongs to the folder's own logical
        visits; and the visit's ``grab_data`` slice of those bytes has zero
        rows and the declared required columns.  Each retained output is
        registered in *outputs* for the builder whether or not a visit is
        proved.  A nonzero exit raises ``CalledProcessError``.

        The decode here only screens ownership.  The visit slice, and the
        builder's frame when the request is not wholly proved, are decoded by
        ``grab_data`` itself from the retained file (:func:`_handed_wave_output`
        hands it no frame), so no cached byte depends on this excluded code.
        The retained file is a hard link to the published output (#1748): an
        in-place, non-atomic rewrite of that path by a foreign writer would
        reach it; the library's own writers replace atomically.
        """
        scheme_entry = self._materialization_entry(method_name)
        required = _required_scheme_columns(scheme_entry)
        folders: dict[str, list[str]] = {}
        for w in candidates:
            folders.setdefault(self.wave_folder_map.get(w, w), []).append(w)
        proven = {}
        for folder, visits in folders.items():
            owner = self[visits[0]]
            script = owner.file_path / '_' / f'{method_name}.py'
            public = owner._script_parquet_candidates(method_name)[0]
            public.parent.mkdir(parents=True, exist_ok=True)
            retained = Path(held.enter_context(tempfile.TemporaryDirectory(
                prefix=_WAVE_HANDOFF_PREFIX, dir=public.parent.absolute()))) / public.name
            # This is still the existing #1829 direct dispatch, including
            # for scripts that do not admit a new Country publication proof.
            scope = _OWNED_WAVE_SCOPE.get()
            admitted = scope is not None and scope.admits(owner, method_name, script)
            with _launch_wave_stamp(owner, method_name):  # GH #2079
                _run_retained_wave_leaf(script, retained, self.file_path.parent)
            if not retained.is_file():
                continue
            if admitted:
                scope.record(owner, retained)
            outputs[(self.name, method_name, str(public.absolute()))] = retained
            with open(retained, 'rb') as stream:
                frame, _ = _read_parquet_with_index_policy(stream)
            produced = map_index(frame)
            own = _logical_folder_visits(self, folder)
            if ('t' not in (produced.index.names or [])
                    or not set(map(str, produced.index.get_level_values('t'))) <= own):
                continue  # rows outside this folder's own visits prove nothing
            for w in visits:
                try:
                    visit, origin = self[w].grab_data(method_name, _with_origin=True)
                except KeyError as error:
                    # As build_wave does for the same call (GH #1281 ledger, section 4):
                    # a declared wave's config failure is not absence.
                    raise DeclaredWaveConfigError(
                        f"{self.name}/{w}: declared table {method_name!r} "
                        f"failed with KeyError: {error}. Check this wave's "
                        "configuration and source columns."
                    ) from error
                present = (set(map(str, visit.columns))
                           | {n for n in visit.index.names if n is not None})
                if ((origin != 'parquet' and not isinstance(origin, _OwnedWaveArtifact))
                        or not isinstance(visit, pd.DataFrame)
                        or len(visit) or any(c not in present for c in required)):
                    continue
                # load_from_waves' per-wave stage 2, on a frame with no rows to walk.
                visit = self._augment_index_from_related_tables(visit, scheme_entry, w)
                proven[w] = _normalize_dataframe_index(visit, scheme_entry, w, method_name,
                                                       country=self.name)
        return proven

    def _finish_proven_empty(self, method_name: str, waves: list[str],
                             proven: dict[str, pd.DataFrame], currency: str | None):
        """Finalize a wholly proven-empty request as ``finish_frame`` does."""
        scheme_entry = self._materialization_entry(method_name)
        backend = scheme_entry.get('materialize')
        frame = pd.concat([proven[w] for w in dict.fromkeys(waves)], axis=0, sort=False)
        frame.attrs[_CONSTRUCTED_EMPTY_ATTR] = True  # an answer, never a cache
        finalized = self._finalize_result(frame, scheme_entry, method_name, currency=currency)
        self._assert_built_required_columns(
            finalized, method_name, scheme_entry,
            self._is_script_path(method_name, backend.lower() if isinstance(backend, str) else None,
                                 waves),
            successful_empty=True)
        return finalized

    @build_transform()  # orchestrator: nested safe_concat_dataframe_dict / load_from_waves bake cross-wave
                        # alignment+concat into the parquet, not re-applied on read (#522, round-6)
    def _aggregate_wave_data(self, waves: list[str] | None = None, method_name: str | None = None,
                             currency: str | None = None,
                             _make_wave_inputs_only=None,
                             _food_empty_evidence: _FoodAcquiredEmptyEvidence | None = None
                             ) -> pd.DataFrame | dict[str, Any]:
        """Aggregates data across multiple waves using a single dataset method.

        If the required `.parquet` file is missing, it requests `Makefile` to
        generate only that file.

        ``currency`` is forwarded to :meth:`_finalize_result` to optionally
        attach the ISO 4217 currency label (monetary tables only).
        ``_make_wave_inputs_only`` is internal child plumbing for explicit
        physical Other-wave prerequisites; it prepares those paths and returns
        without a country build, finalization or live cache promotion.
        """
        if method_name not in self.data_scheme+['other_features', 'updated_ids']:
            warnings.warn(f"Data scheme does not contain {method_name} for {self.name}")
            return pd.DataFrame()

        if waves is None:
            waves = self.waves
        else:
            waves = self._validate_waves(waves)
        requested_wave_set = {str(w) for w in waves}

        scheme_entry = self._materialization_entry(method_name)
        materialize_backend = None
        if isinstance(scheme_entry, dict):
            backend_value = scheme_entry.get("materialize")
            if isinstance(backend_value, str):
                materialize_backend = backend_value.lower()
        eth_ordinary_month = (
            (self.name, method_name) == ("Ethiopia", "crop_production") and _date_strict()
            and os.getenv("LSMS_BUILD_BACKEND", "dvc").lower() == "dvc")
        malawi_ordinary_month = _malawi_ordinary_crop_month(self.name, method_name)
        malawi_month_wave = _MALAWI_CROP_MONTH[2]
        malawi_month_selected = malawi_ordinary_month and malawi_month_wave in requested_wave_set
        mali_month_make = (
            (self.name, method_name) == ("Mali", "crop_production")
            and _make_wave_inputs_only is None and _date_strict()
            and os.getenv("LSMS_BUILD_BACKEND", "dvc").lower() == "make")

        ethiopia_month_make = (
            (self.name, method_name) == ("Ethiopia", "crop_production")
            and _make_wave_inputs_only is None and _date_strict()
            and os.getenv("LSMS_BUILD_BACKEND", "dvc").lower() == "make")

        def absent_subset_frame():
            # GH #1099: no wave declaration AND no country builder means an
            # empty answer, not a failed source build.  Asked only after the
            # cache-hit opportunities: covered hits need no extra declaration
            # inspection beyond their existing hash validation.
            # Keep full/unknown requests and genuine country builders on their
            # normal paths, and never infer absence from a source exception.
            requested_waves = {str(w) for w in waves}
            if (requested_waves
                    and requested_waves < {str(w) for w in self.waves}
                    and method_name in self.data_scheme
                    and method_name not in JSON_CACHE_METHODS
                    and isinstance(scheme_entry, dict)
                    and all(method_name not in self[w].data_scheme for w in waves)):
                # _has_country_builder also returns False when make is absent:
                # that is the make backend's existing executable-builder
                # policy, not proof that a configured country rule is absent.
                # Keep the ordinary failure path when its Makefile cannot be
                # inspected; no Makefile needs no tool to establish absence.
                if ((self.file_path / "_" / "Makefile").exists()
                        and not shutil.which("make", path=_script_subprocess_env().get("PATH"))):
                    return None
                if not self._has_country_builder(method_name):
                    return _empty_declared_frame(scheme_entry)
            return None

        # The `assume_cache_fresh` short-circuit: a READ GATE in its own method,
        # excluded from the build fingerprint (GH #1040).
        df_cached = (None if mali_month_make or ethiopia_month_make
                     else self._read_assumed_fresh_cache(method_name, waves))
        recovery_miss = df_cached if isinstance(df_cached, tuple) else None
        if recovery_miss is None and df_cached is not None:
            return self._finalize_result(df_cached, scheme_entry, method_name, currency=currency)

        if method_name not in JSON_CACHE_METHODS:
            # Both public calls and test_all_data_schemes() reach this
            # point before writing a country product.
            self._load_optional_panel_ids()

        def safe_concat_dataframe_dict(df_dict):
            # Use the superset of all index levels as the reference order,
            # preserving declaration order from the first DataFrame.
            all_names: list[str] = []
            for df in df_dict.values():
                for name in df.index.names:
                    if name not in all_names:
                        all_names.append(name)
            reference_order = all_names

            aligned_dfs = {}
            for key, df in df_dict.items():
                current = list(df.index.names)
                missing = [lvl for lvl in reference_order if lvl not in current]
                if missing:
                    df = df.reset_index()
                    for lvl in missing:
                        df[lvl] = np.nan
                    df = df.set_index(reference_order)
                elif current != reference_order:
                    try:
                        df = df.reorder_levels(reference_order)
                    except (ValueError, KeyError, TypeError) as e:
                        # reorder_levels raises ValueError on level mismatch;
                        # KeyError/TypeError on bad arg shapes.  Re-raise
                        # with a richer message so the offending key is
                        # surfaced.
                        raise ValueError(f"Cannot reorder index levels for '{key}': {e}")
                aligned_dfs[key] = df

            return pd.concat(aligned_dfs.values(), axis=0, sort=False)

        def normalize_wave_frame(w, wave_result, proved_parcel_operand=False):
            observed_walk = None
            if isinstance(wave_result, pd.DataFrame):
                if (
                    'i' in wave_result.index.names
                    and not wave_result.attrs.get('id_converted')
                    and self._updated_ids_cache is not None
                ):
                    # A wave's own build: unwalked (GH #1245, state='raw'
                    # only lets an undecidable wave be renamed; a wave that
                    # is detectably walked is still left alone).
                    if (proved_parcel_operand and _parcel_operand.requests_leaf_walk(
                            wave_result, country=self.name, wave=w, table=method_name)):
                        walks = {w: None}
                        wave_result = id_walk(
                            wave_result, self.updated_ids, state='raw', _parcel_walks=walks)
                        observed_walk = walks[w]
                    else:
                        wave_result = id_walk(wave_result, self.updated_ids, state='raw')
                wave_result = self._augment_index_from_related_tables(
                    wave_result,
                    scheme_entry,
                    w,
                )
                wave_result = _normalize_dataframe_index(wave_result, scheme_entry, w, method_name,
                                                        country=self.name)
            return wave_result, observed_walk

        def output_identity(path):
            """Invocation-local write receipt, not source-content validation."""
            try:
                stat = path.stat()
            except FileNotFoundError:
                return None
            return (stat.st_dev, stat.st_ino, stat.st_size,
                    stat.st_mtime_ns, stat.st_ctime_ns)

        def warm_script_sources(method_name: str, wave: str | None = None) -> None:
            # Same best-effort L1 warmup as the legacy Make/script route.
            try:
                from .local_tools import _warm_dvc_cache_for_feature
                _warm_dvc_cache_for_feature(self, method_name, wave=wave)
            except DVCMetadataCompatibilityError:
                raise
            except Exception:
                # The existing downstream reader keeps its own fallback.
                pass

        def run_owned_country_script(method_name: str) -> tuple[pd.DataFrame, _OrdinaryCountryProducer]:
            """Read only the standalone producer's selected private result."""
            from .local_tools import (_COUNTRY_SCRIPT_MARKER, _COUNTRY_SCRIPT_OUTPUT,
                                      _COUNTRY_SCRIPT_PREFIX)

            script = self.file_path / "_" / f"{method_name}.py"
            canonical = data_root(self.name) / "var" / f"{method_name}.parquet"
            try:
                source = script.read_bytes()
            except FileNotFoundError as error:
                raise RuntimeError(f"{self.name}/{method_name}: missing declared "
                                   f"Country fallback script {script}") from error
            if _COUNTRY_SCRIPT_MARKER not in source.splitlines():
                raise RuntimeError(f"{self.name}/{method_name}: declared Country fallback "
                                   "script has not opted into private output")
            warm_script_sources(method_name)
            canonical.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(prefix=_COUNTRY_SCRIPT_PREFIX,
                                             dir=canonical.parent) as work:
                selected = Path(work).absolute() / canonical.name
                subprocess.run([sys.executable or "python3", str(script),
                                _COUNTRY_SCRIPT_OUTPUT, str(selected)],
                               cwd=script.parent, check=True,
                               env=_script_subprocess_env(self.file_path.parent))
                if selected.is_symlink() or not selected.is_file():
                    raise RuntimeError(f"{self.name}/{method_name}: declared "
                                       "Country fallback script did not write its own output")
                frame = get_dataframe(str(selected))
                _replay_wave_stamp(selected, self.name, method_name, None)
                return map_index(frame), _OrdinaryCountryProducer.OWNED_STANDALONE

        nigeria_date_make_inputs = None
        tanzania_crop_make_inputs = None
        niger_crop_month_make_inputs = None
        mali_crop_month_make_inputs = None
        mali_crop_month_opening_key = None
        ethiopia_crop_month_make_inputs = None
        ethiopia_crop_month_opening_key = None

        def run_make_target(method_name: str, wave: str | None = None, *,
                            strict_country_make: bool = False,
                            _with_output: bool = False,
                            build_root: Path | None = None,
                            wave_only: bool = False,
                            _path_only: bool = False,
                            _prepared_tanzania: bool = False):
            """
            Execute legacy Makefile targets either at the country level or for a specific wave.

            Only the direct non-DVC materialize:make country-builder route
            opts into terminal recipe failures (GH #1288, ledger §4).
            Its private transaction also uses wave_only for declared inputs;
            legacy/default/JSON calls retain the original defaults.
            """
            legacy_wave = _with_output and wave is not None and not wave_only
            live_country = _with_output and wave is None and build_root is None

            def result(value, produced=False, *, retained_empty=False, snapshot=False):
                if live_country:
                    return value, produced, snapshot
                if legacy_wave:
                    # A private zero-row output carries stronger evidence than
                    # an arbitrary public path or a successful exit (#1829).
                    return value, produced, retained_empty
                return (value, produced) if _with_output else value

            # GH #1468 / #914: committed crosswalks are sources. Neither a
            # country nor a wave fallback may execute their offline publisher.
            if method_name in JSON_CACHE_METHODS:
                return result(None)

            base_path = self.file_path if wave is None else self[wave].file_path
            managed_country = (data_root(self.name) if build_root is None
                               else build_root / self.name)
            # Resolve the wave folder for path construction (e.g. '2008-09' -> '2008-15')
            wave_folder = self.wave_folder_map.get(wave, wave) if wave else None
            repo_root = self.file_path.parent
            candidate_make_dirs: list[Path] = []
            if wave is not None:
                candidate_make_dirs.append(base_path / "_")
            candidate_make_dirs.append(self.file_path / "_")

            makefile_dir = next((d for d in candidate_make_dirs if (d / "Makefile").exists()), None)
            makefile_path = makefile_dir / "Makefile" if makefile_dir else None

            script_candidates: list[Path] = []
            if wave is not None:
                script_candidates.append(base_path / "_" / f"{method_name}.py")
            if not wave_only:
                script_candidates.append(self.file_path / "_" / f"{method_name}.py")
            script_path = next((p for p in script_candidates if p.exists()), None)

            output_candidates: list[Path] = []
            if method_name in JSON_CACHE_METHODS:
                if wave is not None:
                    output_candidates.append(base_path / "_" / f"{method_name}.json")
                output_candidates.append(self.file_path / "_" / f"{method_name}.json")
            else:
                # GH #803: outputs are READ from data_root() only.  The in-tree
                # names in ``try_make`` below are Make *targets* for the
                # ``../%/_/<table>.parquet`` pattern rules; a correctly
                # redirected script (to_parquet -> _resolve_data_path) never
                # writes there, so a parquet found in-tree is an artefact of
                # the write-side .pth trap: reported, never read.
                if wave is not None:
                    output_candidates.append(managed_country / wave_folder / "_" / f"{method_name}.parquet")
                if not wave_only:
                    output_candidates.append(managed_country / "var" / f"{method_name}.parquet")
                intree_names = [
                    self.file_path / "var" / f"{method_name}.parquet",
                    self.file_path / "_" / f"{method_name}.parquet",
                ]
                if wave is not None:
                    intree_names = [base_path / "_" / f"{method_name}.parquet"] + intree_names
                for artefact in intree_names:
                    if artefact.exists():
                        _warn_intree_parquet_artefact(artefact, f"{self.name}/{wave or '_'}", method_name)

            # deduplicate while preserving order
            unique_candidates: list[Path] = []
            seen: set[Path] = set()
            for cand in output_candidates:
                if cand in seen:
                    continue
                seen.add(cand)
                unique_candidates.append(cand)

            # A fallback can read the shared country parquet. Its mere
            # presence does not prove this invocation produced it: both make
            # and a no-output script may exit zero and leave it untouched
            # (GH #1590, #1288). When the caller requests proof, check the
            # identity around each successful invocation. Check both paths
            # on a wave fallback. A failed recipe can leave a wave file
            # that a later, unrelated no-op target must not certify (#1748).
            country_output = unique_candidates[-1]
            initial_wave = output_identity(unique_candidates[0]) if legacy_wave else None

            def prior_output():
                return ({path: output_identity(path) for path in unique_candidates}
                        if _with_output else {})

            def produced_candidate(prior):
                for candidate in unique_candidates:
                    shared = (legacy_wave and candidate != country_output
                              and len(_logical_folder_visits(self, wave_folder)) > 1)
                    if shared:
                        # #1829 keeps a private copy for this mixed request.
                        # A peer may remove or replace the public path even
                        # after Make succeeds. Check our own output first.
                        outputs = _PROVEN_WAVE_OUTPUTS.get()
                        key = (self.name, method_name, str(candidate.absolute()))
                        held = outputs.get(key) if outputs else None
                        if held is not None and held.is_file():
                            return read_output(held, True, sibling=True, retained=True)
                    current = output_identity(candidate)
                    if current is None:
                        continue
                    # An unchanged shared file can serve the sibling visit.
                    # An intervening failed recipe cannot qualify its output.
                    sibling = shared and current == initial_wave
                    produced = sibling or current != prior.get(candidate)
                    if legacy_wave and not produced:
                        continue
                    answer = read_output(candidate, produced, sibling=sibling)
                    if answer is not None:
                        return answer
                return None  # keep trying later targets and the private handoff

            if makefile_path is None and script_path is None:
                warnings.warn(f"No Makefile or script found for {self.name}/{wave or '_'} {method_name}.")
                return None if _path_only else result(pd.DataFrame())

            cwd_path = makefile_dir if makefile_dir is not None else script_path.parent
            if method_name in JSON_CACHE_METHODS:
                target_path = unique_candidates[0]
            else:
                target_path = unique_candidates[0]

            target_path.parent.mkdir(parents=True, exist_ok=True)

            private_date_make = None
            if strict_country_make and build_root is not None and _path_only:
                if nigeria_date_make_inputs is not None and method_name == 'interview_date':
                    private_date_make = 'LSMS_NIGERIA_DATE_PRIVATE_MAKE=1'
                elif tanzania_crop_make_inputs is not None and method_name == 'crop_production':
                    private_date_make = 'LSMS_TANZANIA_CROP_MONTH_PRIVATE_MAKE=1'
                elif niger_crop_month_make_inputs is not None and method_name == 'crop_production':
                    private_date_make = 'LSMS_NIGER_CROP_MONTH_PRIVATE_MAKE=1'
                elif mali_crop_month_make_inputs is not None and method_name == 'crop_production':
                    private_date_make = 'LSMS_MALI_CROP_MONTH_PRIVATE_MAKE=1'
                elif ethiopia_crop_month_make_inputs is not None and method_name == 'crop_production':
                    private_date_make = 'LSMS_ETHIOPIA_CROP_MONTH_PRIVATE_MAKE=1'

            def build_env() -> dict[str, str]:
                # `repo_root` is countries_root(), which is NOT importable as
                # `lsms_library`; passing it alone left the child importing
                # whatever the interpreter's .pth pinned.  Keep it (callers
                # have always had it on the path) but lead with the package
                # parent, which is what actually fixes import identity.
                env = _script_subprocess_env(repo_root)
                if method_name not in JSON_CACHE_METHODS:
                    _stamp_child_env(env, _wave_stamp_json(self, method_name))  # GH #2079
                if build_root is not None:
                    env.update(LSMS_DATA_DIR=str(build_root),
                               LSMS_DATA_ROOT=str(build_root),
                               VAR_DIR=str(managed_country / 'var'),
                               LSMS_COUNTRIES_ROOT=str(self.file_path.parent),
                               LSMS_MAKE_BUILD_STACK=json.dumps(
                                   json.loads(env.get('LSMS_MAKE_BUILD_STACK', '[]'))
                                   + [[self.name, method_name]]))
                if private_date_make:
                    # Only the declared Wave producer gets a Date receipt
                    # request. Country concat must consume prepared inputs.
                    _date_script_receipts(env, self.name, method_name,
                                          wave_folder if wave_only else None)
                return env

            def try_make(make_dir: Path):
                if make_dir is None or not (make_dir / "Makefile").exists():
                    return None
                makefile = make_dir / "Makefile"
                # Build Make targets using data_root() paths (primary) since
                # Makefiles now default VAR_DIR to data_root().  Fall back to
                # in-tree target NAMES only if needed (the ``../%/_/`` pattern
                # rules are written with them); the OUTPUT is still looked for
                # under data_root() only (GH #803).  Use absolute paths
                # directly as Make handles them fine.
                make_targets = []
                if method_name in JSON_CACHE_METHODS:
                    make_targets.append(self.file_path / "_" / f"{method_name}.json")
                else:
                    # data_root() targets first (matches Makefile VAR_DIR default)
                    if wave is not None:
                        make_targets.append(managed_country / wave_folder / "_" / f"{method_name}.parquet")
                    if not wave_only:
                        make_targets.append(managed_country / "var" / f"{method_name}.parquet")
                    # In-tree fallbacks
                    if wave is not None:
                        make_targets.append(base_path / "_" / f"{method_name}.parquet")
                    if not wave_only:
                        make_targets.append(self.file_path / "var" / f"{method_name}.parquet")
                        make_targets.append(self.file_path / "_" / f"{method_name}.parquet")
                if mali_crop_month_make_inputs is not None and wave_only:
                    # The pinned pattern rule is relative to the country _/.
                    # An absolute in-tree target silently misses that rule.
                    make_targets = [Path("..") / wave_folder / "_" / f"{method_name}.parquet"]

                if ethiopia_crop_month_make_inputs is not None:
                    # Only these target spellings can enter the reviewed graph.
                    make_targets = [Path("..") / wave_folder / "_" / f"{method_name}.parquet"
                                    if wave_only else managed_country / "var" / f"{method_name}.parquet"]

                for target in make_targets:
                    make_cmd = ["make", "-s"]
                    jobs_flag = _make_jobs_flag()
                    if jobs_flag:
                        make_cmd.append(jobs_flag)
                    if build_root is not None:
                        make_cmd.extend([f'LSMS_DATA_ROOT={build_root}',
                                         f'VAR_DIR={managed_country / "var"}'])
                    if private_date_make:
                        make_cmd.append(private_date_make)
                    if _prepared_tanzania:
                        make_cmd.append(f'LSMS_TANZANIA_{method_name.upper()}_PRIVATE_MAKE=1')
                    make_cmd.append(str(target))
                    make_env = build_env()
                    # GH #381: classify a proven missing requested target
                    # before emitting misleading build-failure diagnostics.
                    # Keep the legacy environment and stdout streaming; only
                    # strict execution forces C locale as before. Unknown or
                    # non-English diagnostics remain conservative failures.
                    run_options = {"stderr": subprocess.PIPE}
                    if strict_country_make:
                        make_env.update(LC_ALL="C", LANGUAGE="C")
                    prior = prior_output()
                    try:
                        built = subprocess.run(make_cmd, cwd=make_dir, check=True,
                                               env=make_env, **run_options)
                        if built.stderr:
                            _reemit_make_stderr(built.stderr)
                        logger.info(f"Makefile executed successfully for {self.name}/{wave or 'ALL'}. Rechecking for {method_name}...")
                    except subprocess.CalledProcessError as error:
                        diagnostics = error.stderr or ""
                        if _make_target_is_missing(diagnostics, target):
                            logger.debug("No Make rule for requested target %s; trying fallbacks.", target)
                            continue
                        if diagnostics:
                            _reemit_make_stderr(diagnostics)
                        if strict_country_make:
                            selected_context = (
                                f" (selected cache {data_root(self.name) / 'var' / f'{method_name}.parquet'})"
                                if build_root is not None else "")
                            raise RuntimeError(
                                f"Make build failed for {self.name}/{method_name} "
                                f"at target {target}{selected_context}; refusing cached output "
                                "and alternate/Python fallbacks after a "
                                "failed country recipe or prerequisite."
                            ) from error
                        warnings.warn(f"Makefile execution failed for {self.name}/{wave or '_'} {method_name}: {error}")
                        continue
                    except FileNotFoundError as error:
                        # Missing Make retains the existing script fallback.
                        warnings.warn(f"Makefile execution failed for {self.name}/{wave or '_'} {method_name}: {error}")
                        continue
                    # Check the data_root candidate locations (GH #803: never in-tree)
                    output = produced_candidate(prior)
                    if output is not None:
                        return output
                return None

            def try_script(script: Path, retained: Path | None = None):
                if script is None or not script.exists():
                    return None
                python_bin = sys.executable or "python3"
                # A selected producer exiting nonzero is a failed build,
                # never proof that this wave lacks the table (GH #1590).
                prior = prior_output()
                env = build_env()
                if retained is not None:
                    env.update({_WAVE_RESULT: str(retained),
                                _WAVE_RESULT_PARENT: str(os.getpid())})
                subprocess.run([python_bin, str(script)], cwd=script.parent, check=True, env=env)
                logger.info(f"Python fallback executed for {script.parent.name}.{method_name}.")
                if retained is not None and retained.is_file():
                    return read_output(retained, True, retained=True)
                return produced_candidate(prior)

            # Pre-warm the DVC cache for this feature's source files
            # before invoking make / the wave script.  See
            # ``_warm_dvc_cache_for_feature`` for design notes; the
            # short version is that one batched ``Repo.fetch`` here
            # amortises DVC's ~93s graph-walk cost (Lustre metadata-
            # bound) over arbitrarily many targets, so the make -j12
            # subprocess that follows sees a warm cache and never
            # contends on ``.dvc/tmp/lock``.  Best-effort: any failure
            # falls through to the per-process retry loop in
            # ``_ensure_dvc_pulled`` (defense in depth).
            if build_root is None:
                warm_script_sources(method_name, wave=wave)

            def read_output(output_path, produced, *, retained=False, sibling=False):
                if _path_only:
                    return output_path
                if output_path.suffix == ".json":
                    with open(output_path, "r", encoding="utf-8") as json_file:
                        return result(json.load(json_file), produced)
                country_candidate = output_path == country_output
                footer = None
                snapshot = False
                if legacy_wave or (live_country and produced):
                    # A peer can publish a different wave or a build from
                    # different inputs while our script exits successfully
                    # without writing anything. Admit and read the same file.
                    with output_path.open("rb") as stream:
                        footer = _CountryCacheFooter(stream)
                        if country_candidate:
                            covered = footer._country_coverage_manifest()
                            needed = requested_wave_set if live_country else {str(wave)}
                            if _CACHE_WAVES_KEY in footer.metadata:
                                if covered is None or not needed.issubset(covered):
                                    return None
                            if _CACHE_HASH_KEY in footer.metadata:
                                expected = self._table_cache_hash(method_name, list(self.waves))
                                if footer._country_hash_grade(expected) != "fresh":
                                    return None
                                snapshot = live_country
                            elif covered is not None:
                                # A marked publication needs a verifiable source.
                                # Legacy country producers write unmarked files.
                                return None
                        elif sibling and not retained:
                            # Shared PP/PH output is eligible only when all
                            # its visits still match the launch stamp (#1829).
                            if not self._wave_file_is_current(output_path, method_name, footer=footer):
                                return None
                        elif sibling or _WAVE_STAMP_KEY in footer.metadata:
                            if _wave_stamp_refusal(footer, self[wave], method_name, after_build=True):
                                return None
                        elif _CACHE_HASH_KEY in footer.metadata:
                            expected = self[wave]._input_hash(method_name)
                            if footer._country_hash_grade(expected) != "fresh":
                                return None
                        df_local, error, _ = _read_open_country_parquet_cache(output_path, stream)
                        if error is not None:
                            raise error
                        # Preserve decoder errors on broken producer output.
                        # A transient footer failure can hide a peer's markers
                        # even when the payload decodes. Do not adopt it.
                        if not footer.parsed:
                            return None
                else:
                    df_local = get_dataframe(str(output_path))
                mapped = map_index(df_local)
                retained_empty = False
                if legacy_wave:
                    if not country_candidate:
                        mapped = _physical_household_keys(
                            mapped, self, method_name, wave, wave_folder)
                    if 't' in mapped.columns and 't' not in mapped.index.names:
                        mapped = mapped.set_index('t', append=True)
                    has_t = 't' in mapped.index.names
                    observed = set(map(str, mapped.index.unique('t'))) if has_t else set()
                    if country_candidate:
                        if covered is None and (not len(mapped)
                                or (has_t and str(wave) not in observed)
                                or (not has_t and len(self.waves) > 1)):
                            return None  # unmarked empty or no evidence of this visit
                    elif has_t and not observed <= _logical_folder_visits(self, wave_folder):
                        return None  # an output from a different physical folder
                    if not len(mapped):
                        # Even a newly written empty parquet must answer
                        # this table before it can earn wave coverage.
                        levels = set(mapped.index.names)
                        if not country_candidate and len(_logical_folder_visits(self, wave_folder)) == 1:
                            # _normalize_dataframe_index supplies t when the
                            # folder identifies a single wave (#1748).
                            levels.add('t')
                        present = levels | set(mapped.columns)
                        if (not set(_declared_index_levels(scheme_entry)) <= levels
                                or not set(_required_scheme_columns(scheme_entry)) <= present):
                            return None
                        retained_empty = retained
                # Replay only a result this invocation will actually use.
                _replay_wave_stamp(output_path, self.name, method_name, wave,
                                   footer=footer, physical_rows=len(df_local))
                return result(mapped, produced, retained_empty=retained_empty, snapshot=snapshot)

            output = None
            if makefile_path is not None:
                output = try_make(makefile_path.parent)

            if output is None and mali_crop_month_make_inputs is not None:
                raise DatetimeParseError(
                    "Mali/crop_production: reviewed prepared Make target did not produce output.")
            if output is None and ethiopia_crop_month_make_inputs is not None:
                raise DatetimeParseError(
                    "Ethiopia/crop_production: reviewed prepared Make target produced no output.")
            if output is None and script_path is not None:
                if (wave is not None and build_root is None and not _path_only
                        and script_path.parent == base_path / "_"):
                    # GH #1748: another cold request can evict a hashless
                    # wave output after this child wrote it but before we
                    # read it. Keep our own published bytes alive through
                    # decode and audit replay, without changing eviction.
                    with tempfile.TemporaryDirectory(
                            prefix=_WAVE_HANDOFF_PREFIX,
                            dir=target_path.parent.absolute()) as tmp:
                        output = try_script(script_path, Path(tmp) / target_path.name)
                else:
                    output = try_script(script_path)

            if output is None:
                logger.warning(f"Data file {target_path} still missing after running fallbacks.")
                return result(None)
            return output

        def private_raw_inputs(root, extra_tables=()):
            # The manifest omits sources already covered by wave hashes;
            # ownership needs the COMPLETE existing source closure instead.
            _, sources = self._make_declared_inputs(
                method_name, _extra_tables=extra_tables, _with_sources=True)
            private_sources = set()
            for source in sources:
                if source.is_relative_to(self.file_path):
                    private_sources.add(root / self.name / source.relative_to(self.file_path))
                elif source.is_relative_to(data_root()):
                    private_sources.add(root / source.relative_to(data_root()))
            return private_sources

        def inspect_private_input(root, relative, table, raw_inputs, verify_inputs=None):
            """Validate a named OLD private input; fresh outputs stay strict.

            This root is the caller's transaction, not the live data_root used
            by the core rejection helper. Never grant live deletion.
            """
            path = root / relative
            parts = relative.parts
            if (relative.is_absolute() or not parts or parts[0] != self.name
                    or relative.name != f'{table}.parquet'
                    or not ((len(parts) == 3 and parts[1] == 'var')
                            or (len(parts) == 4 and parts[2] == '_'))
                    or path.is_symlink()
                    or path.resolve() != root.resolve() / relative):
                raise RuntimeError(f'{self.name}/{method_name}: unsafe private Make input {path}')
            if not path.is_file():
                return False
            source = self.file_path / relative.relative_to(self.name)
            sidecars = [p.with_name(p.name + '.dvc') for p in (source, path)]
            if (path in raw_inputs or path.stat().st_nlink > 1
                    or path.resolve().is_relative_to(countries_root().resolve())
                    or any(p.exists() or p.is_symlink() for p in sidecars)
                    or (source.exists() and path.samefile(source))):
                get_dataframe(str(path))  # source errors retain the strict reader
                return True
            _, error, observed = _read_managed_parquet_cache(
                path, check_null=True, engine='pyarrow')
            if error is None:
                return True
            if verify_inputs is not None:
                verify_inputs()
            # Recheck provenance and opened identity before removing ONLY the
            # private old entry. New producer output never enters this branch.
            if (path in raw_inputs or path in private_raw_inputs(root)
                    or path.is_symlink() or path.resolve() != root.resolve() / relative
                    or any(p.exists() or p.is_symlink() for p in sidecars)
                    or (source.exists() and path.exists() and path.samefile(source))):
                raise error
            try:
                current = path.lstat()
            except FileNotFoundError:
                return False
            if observed.st_nlink > 1 or current.st_nlink > 1:
                raise error
            fields = ('st_dev', 'st_ino', 'st_size', 'st_mtime_ns', 'st_ctime_ns')
            if any(getattr(current, field) != getattr(observed, field) for field in fields):
                raise RuntimeError(f'Private Make input changed while rejecting unreadable entry: {path}') from error
            path.unlink()
            warnings.warn(f'Unreadable private Make input at {path} ({error!r}); '
                          'rebuilding through its normal private owner', UserWarning, stacklevel=3)
            return False

        def prepare_make_waves(root, selected_paths=None, verify_inputs=None, *,
                               nigeria_w5_columns=None):
            # One authoritative preparation route for selected and Other wave
            # inputs (ledger §2/§4). Physical dedup retains every logical label.
            inputs = self._make_wave_inputs(method_name)
            if selected_paths is not None and not set(selected_paths) <= {str(p) for p in inputs}:
                raise RuntimeError(f'{self.name}/{method_name}: unknown declared Make wave input')
            raw_inputs = private_raw_inputs(root)
            prepared = []
            for relative, (logical, yaml_path) in inputs.items():
                if selected_paths is not None and str(relative) not in selected_paths:
                    continue
                path = root / relative
                # Only a newly opened output from the reviewed W5 leaf earns
                # schema evidence. A copied or replaced input remains opaque.
                w5_owned = (nigeria_w5_columns is not None and relative == _NIGERIA_W5_DATE_PATH
                            and path not in raw_inputs and not os.path.lexists(path))
                validated = inspect_private_input(
                    root, relative, method_name, raw_inputs, verify_inputs)
                if not validated:
                    if yaml_path:
                        env = _script_subprocess_env(self.file_path.parent)
                        env.update(LSMS_DATA_DIR=str(root), LSMS_DATA_ROOT=str(root),
                                   VAR_DIR=str(root / self.name / 'var'),
                                   LSMS_COUNTRIES_ROOT=str(self.file_path.parent),
                                   LSMS_MAKE_BUILD_STACK=json.dumps(
                                       json.loads(env.get('LSMS_MAKE_BUILD_STACK', '[]'))
                                       + [[self.name, method_name]]))
                        code = (
                            'import json, sys; from lsms_library.country import Country; '
                            'Country(sys.argv[1], preload_panel_ids=False)'
                            '._materialize_make_yaml(sys.argv[2], json.loads(sys.argv[3]))')
                        subprocess.run([sys.executable, '-c', code, self.name,
                                        method_name, json.dumps(logical)],
                                       cwd=self.file_path, env=env, check=True)
                    else:
                        run_make_target(method_name, wave=logical[0],
                                        strict_country_make=True, wave_only=True,
                                        build_root=root, _path_only=True)
                if (not path.is_file() or path.is_symlink()
                        or path.resolve() != root.resolve() / relative):
                    raise RuntimeError(f'{self.name}/{method_name}: declared '
                                       f'Make wave {logical} produced no safe output at {path}')
                if not validated:
                    if w5_owned:
                        with path.open('rb') as stream:
                            frame, error, opened = _read_open_country_parquet_cache(path, stream)
                        if error is not None:
                            raise error  # retain the strict fresh-output policy
                        identity = (opened.st_dev, opened.st_ino, opened.st_size,
                                    opened.st_mtime_ns, opened.st_ctime_ns)
                        if (identity == output_identity(path)
                                and opened.st_nlink == 1 and not frame.empty
                                and 't' in frame.index.names
                                and tuple(frame.columns) == _NIGERIA_W5_DATE_COLUMNS
                                and set(map(str, frame.index.get_level_values('t')))
                                    == _NIGERIA_W5_DATE_VISITS):
                            nigeria_w5_columns.append(identity)
                    else:
                        get_dataframe(str(path))  # fresh output: strict, never a second repair
                prepared.append(path)
            return prepared

        if _make_wave_inputs_only is not None:
            # Internal child-only entry: never used by default/JSON/legacy
            # callers, and never finalizes or promotes a country table.
            prepare_make_waves(data_root(), _make_wave_inputs_only)
            return None

        def require_requested_waves(frame, completed, *, exhausted=False):
            # GH #1748: check this invocation's evidence. Another process can
            # publish a different subset (or none) while we serve our result.
            # A successful empty wave counts. An unproven stage fallback may
            # have usable rows (#1590) but still earns no coverage on disk.
            if completed is None or method_name in JSON_CACHE_METHODS:
                return frame
            missing = requested_wave_set.difference(map(str, completed))
            if missing and isinstance(frame, pd.DataFrame) and 't' in frame.index.names:
                missing.difference_update(map(str, frame.index.unique('t')))
            lost = sorted(w for w in missing if method_name in self[w].data_scheme)
            if lost:
                message = (f"{self.name}/{method_name}: no output for requested wave(s) "
                           f"{', '.join(lost)}. Check the wave producer and retry the build.")
                if exhausted:
                    # Keep the diagnostic, including the attempted cache path
                    # (#381), when every producer failed to materialize a file.
                    raise LostWaveError(
                        f"{message}\n\n{_rebuild_failure_message(self.name, method_name)}",
                        self.name, method_name, lost)
                raise LostWaveError(message, self.name, method_name, lost)
            return frame

        def load_from_waves(waves, *, evict_country_cache=False, country_builder=True,
                            _with_coverage=False, _observe_no_cache_schema=False,
                            _recover_local_shocks=frozenset(), _withdraw_unwired=None):
            completed_waves = []
            direct_food_empty = []

            def result(value, coverage=None, *, direct_empty=(), provenance=None, columns=None):
                if coverage is None:
                    coverage = completed_waves
                if not _with_coverage:
                    return require_requested_waves(value, coverage)
                return (value, list(coverage),
                        list(direct_empty), provenance, columns)

            empty = absent_subset_frame()
            if empty is not None:
                return result(empty)
            # GH #381: prove missing current wiring before impossible fallback
            # work. Cache hits and healthy unsupported subsets returned above.
            # A partial DVC stage map is still a configured producer: the
            # existing multiwave resolver is all-or-none, so ask per wave.
            unwired = False
            if (waves and method_name in self.data_scheme
                    and method_name not in JSON_CACHE_METHODS
                    and requested_wave_set >= {str(w) for w in self.waves}):
                try:
                    unwired = (
                        not self._legacy_can_build(method_name, waves)
                        and not any(self._resolve_materialize_stages(method_name, [w])
                                    for w in waves))
                except Exception:
                    # Optional diagnostic proof must not replace an uncertain
                    # inspection with absence; retain the original build route.
                    pass
            if unwired:
                if _withdraw_unwired is not None:
                    _withdraw_unwired()
                raise RuntimeError(
                    f"Could not materialize {self.name}/{method_name}: no configured "
                    "wave source or country builder for requested waves "
                    f"{list(waves)}. This describes current table wiring, not "
                    "upstream data availability.")
            owned_scope = _OWNED_WAVE_SCOPE.get()
            physical_absences = (
                self._owned_mixed_wave_absences(method_name, waves)
                if (_with_coverage and owned_scope is not None
                    and owned_scope.country is self and owned_scope.table == method_name)
                else frozenset())
            if (self.name == 'Tanzania' and method_name == 'crop_production' and country_builder
                    and physical_absences and physical_absences == frozenset(waves)
                    and self._owns_tanzania_old_crop_answer(method_name, owned_scope)):
                # Do not run the opaque legacy Country compiler against the
                # live tree, including the eviction before an ordinary build.
                # Use its actual mapped response, never a declaration-only
                # empty frame, and do not publish coverage for that response.
                def check_authority():
                    if not self._owns_tanzania_old_crop_answer(method_name, owned_scope):
                        raise CountryInputGenerationError(
                            f'{self.name}/{method_name}: private old-wave answer lost its reviewed producer')

                with self._make_build_root(method_name, _answer_only=True) as transaction:
                    root, key, verify, _, _ = transaction
                    if key != owned_scope.opening_key:
                        raise CountryInputGenerationError(
                            f'{self.name}/{method_name}: inputs changed before the private old-wave answer')
                    check_authority()
                    answer, _ = run_make_target(method_name, build_root=root, _with_output=True)
                    verify()
                    check_authority()
                    if not isinstance(answer, pd.DataFrame) or answer.empty:
                        raise _rebuild_failure_error(self.name, method_name)
                    return answer, None, [], None, None

            # Hashless (script-written) L2-wave parquets can't self-invalidate,
            # so evict them at the start of every wave-rebuild descent; the loop
            # below then re-runs Make/the script from source rather than reusing
            # a stale wave parquet.  Closes residual F1 (GH #479) for the
            # partial-cache (country parquet absent) and LSMS_NO_CACHE paths,
            # which previously fell through to a wave rebuild WITHOUT eviction
            # (eviction formerly fired only in the `freshness == "stale"`
            # branch, reachable only when the L2-country parquet exists).  This
            # lives INSIDE load_from_waves -- not earlier in the rebuild descent
            # -- so it touches only the wave-rebuild path and never the DVC
            # materialize-stage read path (`collect_stage_outputs`), whose stage
            # outputs share the {wave}/_/{table}.parquet location and must not be
            # evicted before being read.  Selective (deletes only hashless
            # parquets; stamped YAML waves self-invalidate per-wave); never runs
            # on a warm hit (the cache read returns before any rebuild descent).
            self._evict_hashless_wave_caches(method_name)

            plot_absences = set()
            if (_with_coverage and owned_scope is not None and owned_scope.country is self
                    and owned_scope.table == method_name and self.name == 'Malawi'
                    and method_name in ('plot_inputs', 'plot_labor')
                    and not self._has_logical_table_waves):
                enrolled = self.resources.get('Independent Wave Leaves', {}).get(method_name, {})
                absences = enrolled.get('completed_absences')
                if isinstance(absences, list) and all(isinstance(w, str) for w in absences):
                    registered = self.waves
                    folders = [self.wave_folder_map.get(w, w) for w in registered]
                    plot_absences = {w for w in absences if w in registered and folders.count(w) == 1
                                     and w not in owned_scope.scripts
                                     and self.wave_folder_map.get(w, w) == w}

            def build_wave(w):
                """Stage 1 -- the expensive, wave-independent part of the
                walk: the YAML extraction or the ``make``/script run for ONE
                wave. Legacy fallbacks that may target the shared country
                output run later in the ordered parent loop (GH #1590).
                ``_parallel_waves`` only schedules these primary getters."""
                wave_obj = self[w]
                wave_has_table = method_name in wave_obj.data_scheme
                wave_result = None
                successful_empty = False
                direct_empty = False
                primary_yaml = False
                primary_owned_wave = False
                primary_parcel_operand = False
                observe_no_cache = False
                completed = not wave_has_table

                if wave_has_table:
                    try:
                        getter = getattr(wave_obj, method_name)
                        # Explicit opt-in only: old/custom getters and grab_data
                        # overrides keep their original invocation (ledger 1292).
                        try:
                            supports_origin = (
                                '_with_origin' in inspect.signature(getter).parameters
                                and '_with_origin' in inspect.signature(
                                    wave_obj.grab_data).parameters)
                        except (AttributeError, TypeError, ValueError):
                            supports_origin = False
                        if supports_origin and method_name not in JSON_CACHE_METHODS:
                            empty_crop = (_EthiopiaEmptyCropRead(w) if eth_ordinary_month
                                          and getattr(wave_obj.grab_data, '__func__', None) is Wave.grab_data
                                          and not wave_obj.resources.get(method_name) else None)
                            if empty_crop is None:
                                observe_no_cache = (_observe_no_cache_schema
                                                    and _stock_no_cache_yaml_getter(method_name, wave_obj, getter))
                                # The ordered parent can still try a wave script after
                                # this probe, except for the strict crop routes below.
                                strict = eth_ordinary_month or (malawi_ordinary_month and w == malawi_month_wave)
                                with _wave_fallback_probe(wave_obj, method_name, enabled=not strict):
                                    if observe_no_cache:
                                        token = _wave_column_schema.NO_CACHE_WAVE.set((wave_obj, method_name))
                                        try:
                                            wave_result, origin = getter(_with_origin=True)
                                        finally:
                                            _wave_column_schema.NO_CACHE_WAVE.reset(token)
                                    elif w in _recover_local_shocks:
                                        token = _wave_column_schema.LOCAL_SHOCK_WAVE.set((wave_obj, method_name, None))
                                        try:
                                            wave_result, origin = getter(_with_origin=True)
                                        finally:
                                            _wave_column_schema.LOCAL_SHOCK_WAVE.reset(token)
                                    else:
                                        wave_result, origin = getter(_with_origin=True)
                            else:
                                token = _ETHIOPIA_EMPTY_CROP_READ.set(empty_crop)
                                try:
                                    wave_result, origin = getter(_with_origin=True)
                                finally:
                                    _ETHIOPIA_EMPTY_CROP_READ.reset(token)
                            if (w in _recover_local_shocks
                                    and isinstance(origin, _wave_column_schema.OpaqueCurrentYAMLOrigin)):
                                recovered = _recover_local_tanzania_shocks(wave_obj, getter)
                                if recovered is not None:
                                    wave_result, origin = recovered
                            yaml_frame = (bool(wave_obj.resources.get(method_name))
                                          and origin in ('memory', 'parquet', 'materialized')
                                          and isinstance(wave_result, pd.DataFrame))
                            primary_yaml = (yaml_frame and _with_coverage
                                            and getattr(wave_obj.grab_data, '__func__', None) is Wave.grab_data)
                            primary_owned_wave = (_with_coverage and isinstance(origin, _OwnedWaveArtifact)
                                                  and isinstance(wave_result, pd.DataFrame)
                                                  and not wave_obj.resources.get(method_name)
                                                  and getattr(wave_obj.grab_data, '__func__', None) is Wave.grab_data)
                            primary_parcel_operand = (
                                _parcel_operand.is_pilot(self.name, method_name, w)
                                and origin == 'parquet'
                                and not wave_obj.resources.get(method_name)
                                and getattr(wave_obj.grab_data, '__func__', None) is Wave.grab_data
                            )
                            proved_empty_crop = (empty_crop is not None and empty_crop.physical_zero
                                                 and origin == 'parquet'
                                                 and isinstance(wave_result, pd.DataFrame)
                                                 and set(_declared_index_levels(scheme_entry)) <= set(wave_result.index.names)
                                                 and set(_required_scheme_columns(scheme_entry))
                                                 <= set(wave_result.index.names) | set(wave_result.columns))
                            successful_empty = (yaml_frame or primary_owned_wave or proved_empty_crop) and len(wave_result) == 0
                            direct_empty = (method_name == 'food_acquired'
                                            and successful_empty and origin == 'memory'
                                            # The registered food producer supplies the food-only
                                            # build fingerprint; this identity check is not a shared
                                            # dependency on its implementation.
                                            and getattr(getter, '__func__', None) is getattr(Wave, method_name)
                                            and getattr(wave_obj.grab_data, '__func__', None) is Wave.grab_data)
                        else:
                            wave_result = getter()
                        completed = successful_empty or (
                            isinstance(wave_result, pd.DataFrame) and not wave_result.empty
                        ) or isinstance(wave_result, dict)
                    except KeyError as error:
                        # GH #1281 (ledger §4): a declared wave's config or
                        # hook failure is not absence. Stop before concat can
                        # cache the remaining waves under the current hash.
                        raise DeclaredWaveConfigError(
                            f"{self.name}/{w}: declared table {method_name!r} "
                            f"failed with KeyError: {error}. Check this wave's "
                            "configuration and source columns."
                        ) from error
                    # AttributeError from a declared getter/hook is a build
                    # defect, not absence. Let the original error propagate,
                    # including through the parallel-wave relay (GH #1590).

                # _parallel_waves keeps this second payload opaque. Proof is
                # per invocation, not a worker-local mutable closure or attrs.
                # The ordinary #1292 triple remains the unmarked result.
                # YAML path ownership is weaker than a direct food zero.
                outcome = (wave_result, successful_empty, completed)
                if not wave_has_table and w in physical_absences:
                    if self.name == 'Tanzania':
                        from ._logical_waves import LogicalTableWave
                        reviewed = (type(wave_obj) is LogicalTableWave and wave_obj.wave_folder == '2008-15'
                                    and wave_obj.file_path == self.file_path / '2008-15')
                    else:  # Niger: the proof describes two separate physical folders.
                        reviewed = (type(wave_obj) is Wave and wave_obj.wave_folder == w
                                    and wave_obj.file_path == self.file_path / w)
                    if reviewed:
                        return wave_has_table, (*outcome, 'reviewed-physical-wave-absence')
                if (not wave_has_table and type(wave_obj) is Wave
                        and (w in plot_absences or (_with_coverage and type(self) is Country))):
                    # A missing config or shared physical folder is not evidence.
                    # Reuse the direct physical no-producer checks from the
                    # reviewed Malawi plot case (ledger 1742-ordinary-structural-absence §2).
                    path = wave_obj.file_path
                    config = path / '_'
                    recipe = config / 'data_info.yml'
                    script = config / f'{method_name}.py'
                    if (wave_obj.wave_folder == w and path == self.file_path / w
                            and not path.is_symlink() and config.is_dir() and not config.is_symlink()
                            and recipe.is_file() and not recipe.is_symlink()
                            and not os.path.lexists(script)):
                        resources = wave_obj.resources
                        if w in plot_absences and method_name not in resources:
                            outcome = (*outcome, 'reviewed-malawi-plot-absence')
                        elif (isinstance(resources, dict) and method_name not in resources
                              and cached_file_hash(recipe) is not None):
                            outcome = (*outcome, 'ordinary-structural-absence')
                if direct_empty:
                    return wave_has_table, (*outcome, 'direct-food-empty')
                stock_supplier = (wave_has_table
                                  and getattr(getter, '_ordered_column_supplier', None)
                                  is _wave_column_schema.DirectYAMLSchemaOrigin)
                if primary_owned_wave:
                    if stock_supplier and not _no_cache():
                        return wave_has_table, (*outcome, origin, 'owned-schema')
                    return wave_has_table, (*outcome, origin)
                if primary_parcel_operand:
                    return wave_has_table, (*outcome, 'parcel-operand-parquet')
                if primary_yaml:
                    if _no_cache() and not observe_no_cache:
                        return wave_has_table, (*outcome, 'yaml')
                    stock_wrapper = _stock_explicit_yaml_wrapper(method_name, wave_obj, getter)
                    if ((stock_supplier or (method_name == 'cluster_features' and stock_wrapper))
                            and isinstance(origin, _wave_column_schema.DirectYAMLEmptySchemaOrigin)):
                        return wave_has_table, (*outcome, 'direct-yaml-empty-schema')
                    emitted = (isinstance(origin, _wave_column_schema.DirectYAMLSchemaOrigin)
                               and (stock_supplier or stock_wrapper))
                    return wave_has_table, (*outcome, 'direct-yaml-schema' if emitted else 'yaml')
                return wave_has_table, outcome

            # GH #797: fan stage 1 out over a fork pool, one worker per
            # distinct make target (waves sharing a folder build serially in
            # ONE worker -- see ``_parallel_waves.group_waves_by_target``).
            # ``None`` means "stay serial" (LSMS_BUILD_WORKERS=1, one target,
            # one visible CPU, or already inside a worker): the loop below
            # then calls ``build_wave`` inline, in wave order, which is the
            # pre-#797 code path unchanged.  Either way stage 2 (id_walk,
            # index augmentation, the grain-audited normalisation, concat)
            # runs HERE, in the parent, in wave order.
            # The folder map is resolved through ``self[w]`` (the same lookup
            # ``grab_data`` uses for its make target).  ``getattr`` with the wave
            # itself as fallback: tests stub ``__getitem__`` with bare
            # namespaces that carry no ``wave_folder``.
            targets = {w: getattr(self[w], 'wave_folder', w) for w in waves}
            prebuilt = _parallel_waves.prebuild(
                build_wave, waves, targets, country=self.name, table=method_name)
            target_positions: dict[str, list[int]] = {}
            if owned_scope is not None:
                for pos, w in enumerate(waves):
                    target_positions.setdefault(targets[w], []).append(pos)
            seen_primary, deferred, staged = {}, [], {}

            def sibling_positions(pos):
                w = waves[pos]
                return (peer for peer in target_positions.get(targets[w], ()) if waves[peer] != w)

            def has_unqualified_sibling(pos, artifact):
                unqualified = False
                for peer in sibling_positions(pos):
                    if prebuilt is not None:
                        # Inspect, do not replay another wave's warnings or
                        # failure ahead of its normal ordered turn.
                        payload = prebuilt[waves[peer]]
                        if payload.get('error'):
                            return False  # its actual failure wins, no legacy retry
                        outcome = payload['result']
                    else:
                        outcome = seen_primary[peer][1]
                    evidence = outcome[3] if len(outcome) > 3 else None
                    if isinstance(evidence, _OwnedWaveArtifact):
                        if evidence != artifact:
                            return False  # ordered pass raises the existing conflict
                    else:
                        unqualified = True
                return unqualified
            results = {}
            parcel_operand_parts = {}
            parcel_operand_walks = {}
            empty_witnesses = []
            barren_outcomes = []
            only_yaml_wave_attempts = True
            only_owned_wave_attempts = bool(waves)
            # For these reviewed Malawi tables, an undeclared visit completes
            # planned coverage without a producer attempt. This is neutral
            # only for positive publication, never for empty-result inference.
            only_owned_plot_attempts = (owned_scope is not None and self.name == 'Malawi'
                                        and method_name in ('plot_inputs', 'plot_labor'))
            only_owned_physical_attempts = bool(physical_absences)
            owned_by_folder: dict[str, _OwnedWaveArtifact] = {}
            unproved_empty_waves = []
            wave_columns = {}
            empty_yaml_visits = {}
            absent_visits = {}
            # Stage 1 and ordinary Stage 2 stay in requested order. The
            # serial second pass visits only earlier owned empties which
            # needed another selected sibling's already-captured result.
            for pos in chain(range(len(waves)), deferred):
                w = waves[pos]
                if prebuilt is not None:
                    # Replays this wave's captured warnings and ledger entries
                    # before its post stage, so the parent-side order of
                    # side effects matches a serial build; re-raises the
                    # wave's exception (original type) if it failed.
                    wave_has_table, outcome = _parallel_waves.relay(
                        prebuilt[w], country=self.name, table=method_name)
                elif pos in seen_primary:
                    wave_has_table, outcome = seen_primary[pos]
                else:
                    wave_has_table, outcome = build_wave(w)
                    if owned_scope is not None:
                        seen_primary[pos] = (wave_has_table, outcome)
                wave_result, successful_empty, completed, *producer = outcome
                artifact = producer[0] if producer and isinstance(producer[0], _OwnedWaveArtifact) else None
                if (artifact is not None and successful_empty and prebuilt is None
                        and any(peer not in seen_primary for peer in sibling_positions(pos))):
                    deferred.append(pos)
                    continue
                suspect_empty = (artifact is not None and successful_empty
                                 and has_unqualified_sibling(pos, artifact))
                if suspect_empty:
                    # The exact empty from A cannot complete a cohort with
                    # opaque sibling bytes. Recover through the old Wave
                    # path if possible, without treating it as confirmation.
                    unproved_empty_waves.append(w)
                    successful_empty = completed = False

                # GH #1590: legacy fallbacks can all name the SAME country
                # output. Run them only here, after primary workers have all
                # joined, so a sibling's write cannot certify a no-op call.
                # Primary getters and shared wave-folder grouping stay parallel;
                # this deliberately serializes only the legacy fallback work.
                use_legacy = wave_has_table and not successful_empty and (
                    wave_result is None
                    or (isinstance(wave_result, pd.DataFrame) and wave_result.empty)
                )

                owned = artifact is not None and not use_legacy
                if owned:
                    # #797 may retry just one failed logical label in the
                    # parent. Two positive labels can then cite different
                    # physical artifacts, even under the same opening key.
                    prior = owned_by_folder.setdefault(artifact.folder, artifact)
                    if (prior != artifact or owned_scope is None
                            or artifact.opening_key != owned_scope.opening_key
                            or artifact.folder != self[w].wave_folder):
                        raise CountryInputGenerationError(
                            f"{self.name}/{method_name}/{w}: conflicting owned Wave artifacts "
                            f"for physical folder {artifact.folder}; refusing to publish its cache")
                only_owned_wave_attempts &= owned
                only_owned_plot_attempts &= owned or (
                    not wave_has_table and completed and not use_legacy
                    and producer == ['reviewed-malawi-plot-absence'])
                only_owned_physical_attempts &= owned or (
                    not wave_has_table and completed and not use_legacy
                    and producer == ['reviewed-physical-wave-absence'])
                primary_parcel_operand = producer == ['parcel-operand-parquet']
                if wave_has_table and (use_legacy or not producer or owned or primary_parcel_operand):
                    only_yaml_wave_attempts = False  # standalone custody policy stays unchanged
                malawi_month_visit = malawi_ordinary_month and w == malawi_month_wave
                if use_legacy and not (eth_ordinary_month or malawi_month_visit):
                    if suspect_empty:
                        wave = self[w]
                        script = wave.file_path / '_' / f'{method_name}.py'
                        if (owned_scope.admits(wave, method_name, script)
                                and any(p.is_file() for p in wave._script_parquet_candidates(method_name))):
                            wave_result, _ = run_make_target(
                                method_name, wave=w, _with_output=True, wave_only=True)
                    else:
                        wave_result, completed, successful_empty = run_make_target(
                            method_name, wave=w, _with_output=True)
                    # GH #535: run_make_target reads the whole shared folder's
                    # script output, so for a country whose ``waves`` splits one
                    # folder into several quarter-waves (Nigeria PP/PH share one
                    # folder, e.g. 2010Q3 + 2011Q1 -> 2010-11) every quarter
                    # re-injects the same script-tagged rows -- an exact doubling
                    # at concat that surfaces as a false-positive GH #323
                    # "duplicate tuple(s)" warning (plus a wasted 2x build).
                    # Mirror grab_data's per-wave t-filter (~country.py:1092):
                    # keep only the rows whose ``t`` matches the requested wave
                    # ``w``.  No-op for single-t-per-folder tables and for
                    # Tanzania's multi-round folder (``t == wave`` holds there);
                    # ``w`` is never None on this in-loop path.
                    if (isinstance(wave_result, pd.DataFrame)
                            and not wave_result.empty
                            and 't' in (wave_result.index.names or [])):
                        wave_result = _select_wave_rows(wave_result, w)
                elif use_legacy and (eth_ordinary_month or malawi_month_visit):
                    wave_result = None  # no admitted rows to normalize or report grain on
                if malawi_month_visit:
                    try:
                        _require_crop_month_reports(
                            _DATETIME_LEDGER.get((self.name, method_name)), {w: w}, self.name)
                    except DatetimeParseError:
                        if malawi_month_selected:
                            raise
                        wave_result, completed = None, False

                proved_parcel_operand = not use_legacy and (primary_parcel_operand or
                    (owned and _parcel_operand.is_pilot(self.name, method_name, w)))
                wave_result, observed_walk = normalize_wave_frame(w, wave_result, proved_parcel_operand)

                food_empty = (producer == ['direct-food-empty']
                              and _typed_food_acquired_empty(wave_result, scheme_entry))
                has_result = (wave_result is not None
                              and (not isinstance(wave_result, pd.DataFrame) or not wave_result.empty))
                schema = None
                if (_with_coverage and has_result and not use_legacy
                        and ((owned and producer[1:] == ['owned-schema'])
                             or producer == ['direct-yaml-schema'])
                        and isinstance(wave_result, pd.DataFrame)):
                    # Inspect the actual normalized result before concat; the
                    # writer uses the same spelling pass on the combined frame.
                    if _wave_column_schema.capture(wave_result, w) is not None:
                        normalized = _enforce_rejected_column_spellings(wave_result.iloc[:0])
                        if normalized.columns.is_unique:
                            schema = normalized.columns.tolist()
                empty_schema = (_wave_column_schema.capture_empty(wave_result)
                                if successful_empty and not use_legacy
                                and producer == ['direct-yaml-empty-schema'] else None)
                staged[pos] = (wave_has_table, wave_result, successful_empty,
                               completed, food_empty, has_result, proved_parcel_operand,
                               observed_walk, schema, empty_schema,
                               not use_legacy and producer == ['ordinary-structural-absence'])

            # Both the coverage vector and frame (including earlier deferred
            # positive recovery and duplicate requests) follow requested
            # positions rather than stage-2 execution order.
            for pos, w in enumerate(waves):
                (wave_has_table, wave_result, successful_empty, completed,
                 food_empty, has_result, proved_parcel_operand, observed_walk,
                 schema, empty_schema, absent) = staged[pos]
                absent_visits[str(w)] = absent_visits.get(str(w), True) and absent
                # Every repeated visit to this label must certify the same
                # empty emission. A positive result or unknown visit vetoes it.
                if empty_yaml_visits.setdefault(str(w), empty_schema) != empty_schema:
                    empty_yaml_visits[str(w)] = None
                # Coverage is producer evidence, not the surviving t values.
                # An unsupported wave and a proven zero-row result complete;
                # a declared wave with no produced output does not (GH #1590).
                if completed:
                    completed_waves.append(w)
                # A cache expansion can add an unrequested producer
                # (#891). It must neither supply nor veto an empty answer.
                if str(w) in requested_wave_set:
                    barren_outcomes.append(
                        (not wave_has_table and wave_result is None) or successful_empty)
                    if successful_empty:
                        empty_witnesses.append(wave_result)
                if food_empty:
                    direct_food_empty.append(w)
                if has_result:
                    results[w] = wave_result
                    if proved_parcel_operand:
                        parcel_operand_parts[w] = wave_result
                        parcel_operand_walks[w] = observed_walk
                    else:
                        parcel_operand_parts.pop(w, None)
                        parcel_operand_walks.pop(w, None)
                    # Match results[w]'s last positive output, not an earlier
                    # proof from another attempt for the same logical wave.
                    wave_columns.pop(str(w), None)
                    if schema:
                        wave_columns[str(w)] = schema

            if eth_ordinary_month:
                # A selected Wave with no artifact never ran the same-open
                # filter. Require the full requested set before any return or
                # publication, and never delegate this proof to the compiler.
                _require_crop_month_reports(
                    _DATETIME_LEDGER.get((self.name, method_name)),
                    {w: self.wave_folder_map.get(w, w) for w in requested_wave_set}, self.name)
                missing = requested_wave_set - set(map(str, completed_waves))
                if missing:
                    raise DatetimeParseError(
                        "Ethiopia/crop_production: no completed physical Crop Wave for "
                        + ", ".join(sorted(missing)) + "; cannot verify scope under LSMS_DATE_STRICT.")
                country_builder = False
            if malawi_ordinary_month and malawi_month_wave in waves:
                if malawi_month_wave not in completed_waves:
                    if malawi_month_selected:
                        raise DatetimeParseError(
                            "Malawi/crop_production/2016-17: no completed physical Wave MONTH producer.")
                    ledger_key = (self.name, method_name)
                    _DATETIME_LEDGER[ledger_key] = [
                        r for r in _DATETIME_LEDGER.get(ledger_key, ())
                        if r.get("wave") != malawi_month_wave]
                if malawi_month_selected:
                    _require_crop_month_reports(_DATETIME_LEDGER.get((self.name, method_name)),
                                                {malawi_month_wave: malawi_month_wave}, self.name)
                    country_builder = False
            if results:
                if method_name in JSON_CACHE_METHODS:
                    dict_payloads = {k: v for k, v in results.items() if isinstance(v, dict)}
                    df_payloads = {k: v for k, v in results.items() if isinstance(v, pd.DataFrame)}
                    if dict_payloads and not df_payloads:
                        combined: dict[str, Any] = {}
                        combined.update(dict_payloads)
                        return result(combined)
                    results = {k: v for k, v in df_payloads.items() if not v.empty}
                    if not results:
                        return result(pd.DataFrame())

                non_empty_df = {k: df for k, df in results.items() if not df.empty}
                if not non_empty_df:
                    return result(pd.DataFrame())
                owned_publication = (only_owned_wave_attempts
                                     or (only_owned_plot_attempts and bool(owned_by_folder)))
                if only_owned_physical_attempts and owned_by_folder:
                    # This branch has a nonempty answer, and every positive
                    # contributor came from a retained, same-open Wave artifact.
                    provenance = _OrdinaryCountryProducer.OWNED_WITH_PHYSICAL_ABSENCES
                else:
                    provenance = (_OrdinaryCountryProducer.OWNED_WAVE_LEAVES if owned_publication
                                  else _OrdinaryCountryProducer.YAML_WAVES if only_yaml_wave_attempts else None)
                if len(non_empty_df) > 1:
                    combined = safe_concat_dataframe_dict(non_empty_df)
                else:
                    combined = pd.concat(non_empty_df.values(), axis=0, sort=False)
                _parcel_operand.attach_country_build(
                    combined, non_empty_df, country=self.name, table=method_name,
                    proved=parcel_operand_parts, applied_walks=parcel_operand_walks)
                if unproved_empty_waves:
                    logger.warning(
                        f"{self.name}/{method_name}: not caching the selected build because "
                        f"{', '.join(dict.fromkeys(unproved_empty_waves))} had an unqualified physical sibling")
                    require_requested_waves(combined, completed_waves)
                    return combined, None, [], None, None  # answers, not a coverage stamp
                empty_columns = {w: schema for w, schema in empty_yaml_visits.items()
                                 if schema is not None}
                absent_waves = {w for w, absent in absent_visits.items() if absent}
                return result(combined, direct_empty=direct_food_empty, provenance=provenance,
                              columns=(wave_columns, empty_columns, absent_waves))

            if unproved_empty_waves:
                raise CountryInputGenerationError(
                    f"{self.name}/{method_name}: no usable rows after an unqualified physical sibling "
                    f"for {', '.join(dict.fromkeys(unproved_empty_waves))}; refusing to publish its cache")

            if only_owned_wave_attempts and empty_witnesses:
                witness = _constructed_wave_empty(empty_witnesses)
                return result(witness, provenance=_OrdinaryCountryProducer.OWNED_WAVE_LEAVES)

            if eth_ordinary_month and empty_witnesses and all(barren_outcomes):
                witness = _constructed_wave_empty(empty_witnesses)
                return result(witness)

            if (empty_witnesses and all(barren_outcomes) and requested_wave_set
                    and requested_wave_set < {str(w) for w in self.waves}
                    and method_name not in JSON_CACHE_METHODS
                    and not ((self.file_path / '_' / 'Makefile').exists()
                             and not shutil.which('make', path=_script_subprocess_env().get('PATH')))
                    and not self._has_country_builder(method_name)):
                # Keep the original schema, including omissions: the normal
                # finalizer supplies supported fields, then the required gate
                # checks it. Never fabricate declared payload columns here.
                witness = _constructed_wave_empty(empty_witnesses)
                return result(witness, direct_empty=direct_food_empty)

            # GH #1039 (red team r1): the make backend came here because
            # `_has_country_builder` found NO country-level rule or script, so
            # the country fallback below has nothing to run.  It could only
            # fail or -- make answering "nothing to be done" for an existing
            # target it has no rule for -- hand back whatever
            # `var/<t>.parquet` holds, unrestricted to the request: measured,
            # Senegal `livestock(waves=['2021-22'])` served 9,404 rows of
            # 2018-19.  So it is not asked.  A request for every wave that
            # produced nothing is a failed build, as on the default backend;
            # a strict subset whose waves lack the table is a correct EMPTY
            # answer, the 0 rows the default backend serves from a warm cache.
            if not country_builder:
                # A positive witness needs the completed proof above. If that
                # failed, declaration-only construction would fabricate its
                # schema or hide another declared wave's missing outcome.
                if (empty_witnesses
                        or {str(w) for w in waves} >= {str(w) for w in self.waves}):
                    require_requested_waves(None, completed_waves, exhausted=True)
                    raise _rebuild_failure_error(self.name, method_name)
                return result(_empty_declared_frame(scheme_entry))

            # GH #866: no wave produced rows, so the country-level
            # make/script fallback is about to run -- and `try_make` would
            # otherwise be handed the very parquet the read gate refused, call
            # it a successful build, and re-stamp it as fresh.  Remove it
            # first, so make either has no rule (exit 2 -> `try_script` runs
            # the country script) or has one and must actually run the recipe.
            # Gated by the caller: see `evict_country_cache` in
            # `load_dataframe_with_dvc`.
            declared_scripts = (self.resources or {}).get("Country Fallback Scripts")
            use_owned_script = (_with_coverage and isinstance(declared_scripts, list)
                                and method_name in declared_scripts)
            if use_owned_script:
                try:
                    # A lookup for the whole request is all-or-none, so it
                    # can miss a configured stage for only some of its waves.
                    use_owned_script = not any(self._resolve_materialize_stages(method_name, [w])
                                               for w in dict.fromkeys(waves))
                except Exception:
                    use_owned_script = False  # uncertain stage route: keep legacy fallback
            fallback_provenance = None
            snapshot = False
            if use_owned_script:
                # An author declares this independent producer, not just
                # the existence of a script or a plausible Make graph.
                # The parent is the only publisher of the selected live file.
                country_fallback, owned_provenance = run_owned_country_script(method_name)
                # Ownership of this child result cannot fence an earlier
                # opaque Wave fallback that may have written the live name.
                if only_yaml_wave_attempts:
                    fallback_provenance = owned_provenance
                produced = True
            else:
                if evict_country_cache:
                    self._evict_stale_country_cache(method_name)
                country_fallback, produced, snapshot = run_make_target(
                    method_name, wave=None, _with_output=True)
            # A country builder that produced an output remains responsible
            # for its whole request. Its internal concatenation is opaque
            # here (GH1287/1292); never infer completion from observed t.
            if malawi_ordinary_month and malawi_month_wave in waves:
                # A concat/legacy result cannot certify that physical year,
                # even when the legacy part of the request may still use it.
                waves = [w for w in waves if w != malawi_month_wave]
                if isinstance(country_fallback, pd.DataFrame):
                    country_fallback = self._restrict_to_waves(country_fallback, waves)
            if isinstance(country_fallback, dict):
                if country_fallback:
                    return result(country_fallback, waves)
                return result({}, waves)
            if snapshot:
                # A peer published during the last Make/script attempt (#1748).
                # Its own stamp answers this request. Do not replace it with
                # our expanded build set or our audit metadata (#891).
                if not _with_coverage:
                    return self._restrict_to_waves(country_fallback, waves)
                return country_fallback, None, [], None, None
            if isinstance(country_fallback, pd.DataFrame) and not country_fallback.empty:
                if not produced:
                    # GH #1288: preserve the legacy response, not a cache
                    # write. None is distinct from a publishable empty manifest.
                    # Even the Make backend can land here after a wave
                    # produced nothing. Incumbent rows can predate an edit.
                    require_requested_waves(None, completed_waves)
                    if not _with_coverage:
                        return country_fallback
                    return country_fallback, None, [], None, None
                return result(country_fallback, waves, provenance=fallback_provenance)

            require_requested_waves(None, completed_waves, exhausted=True)
            raise _rebuild_failure_error(self.name, method_name)

        def load_json_cache(method_name):
            cache_path = data_root(self.name) / "_" / f"{method_name}.json"
            parquet_path = data_root(self.name) / "_" / f"{method_name}.parquet"
            source_parquet = self.file_path / "_" / f"{method_name}.parquet"
            source_sidecar = source_parquet.with_name(source_parquet.name + '.dvc')
            # Also check in-tree for legacy caches, and parquet variants
            candidates = [
                cache_path,
                self.file_path / "_" / f"{method_name}.json",
                parquet_path,
                source_parquet,
            ]
            for candidate in candidates:
                if candidate.exists():
                    logger.debug(f"Reading {method_name} from cache {candidate}")
                    if candidate.suffix == ".json":
                        return _read_crosswalk_json(candidate, method_name)
                    else:
                        sidecar = candidate.with_name(candidate.name + '.dvc')
                        if (candidate == parquet_path and not candidate.is_symlink()
                                and candidate.resolve() == data_root().resolve() / self.name / '_' / candidate.name
                                and not candidate.resolve().is_relative_to(countries_root().resolve())
                                and not sidecar.exists() and not sidecar.is_symlink()
                                and not source_sidecar.exists() and not source_sidecar.is_symlink()
                                and not (source_parquet.exists() and candidate.samefile(source_parquet))):
                            df, error, observed = _read_managed_parquet_cache(
                                candidate, check_null=True, engine='pyarrow')
                            if error is not None:
                                _reject_unreadable_cache(candidate, observed, error,
                                                         auxiliary_method=method_name)
                                continue
                        else:
                            df = get_dataframe(candidate)
                        # Convert back to dict format expected by panel_ids consumers
                        if hasattr(df, 'to_dict'):
                            return df
                        return df

            # No cached candidate: derive the crosswalk from the waves.  This
            # used to shell out to ``make -s <method>.json`` first, with the
            # parent's environment (no ``_script_subprocess_env``) -- but the
            # JSON is a committed SOURCE or a cache, never a Make product
            # (GH #914: no country Makefile has a ``.json`` target), so the
            # call could only fail and log a misleading "Makefile build
            # failed" warning on every cold Design-B read (Malawi, Nigeria),
            # or raise ``FileNotFoundError`` where ``make`` is absent
            # (GH #964/#968).  Removed in GH #970; nothing here spawns a
            # subprocess, so there is no ``make`` to gate on.
            result = load_from_waves(waves)
            if _is_constructed_empty(result):
                return result  # an answer, never a cache (_CONSTRUCTED_EMPTY_ATTR)

            if isinstance(result, dict):
                cache_path.parent.mkdir(parents=True, exist_ok=True)
                with open(cache_path, 'w', encoding="utf-8") as json_file:
                    json.dump(result, json_file)
                logger.debug(f"Writing {method_name} to cache {cache_path}")
            elif isinstance(result, pd.DataFrame):
                result = _enforce_rejected_column_spellings(result)
                parquet_path = data_root(self.name) / "_" / f"{method_name}.parquet"
                parquet_path.parent.mkdir(parents=True, exist_ok=True)
                to_parquet(result, parquet_path)
                if cache_path.exists():
                    try:
                        cache_path.unlink()
                    except OSError:
                        pass
                logger.debug(f"Writing {method_name} to cache {parquet_path}")
            return result

        def ordinary_schema_no_stage(method_name, stage_scope):
            if type(self) is not Country:
                return False
            try:
                if any(self._resolve_materialize_stages(method_name, [w]) for w in stage_scope):
                    return False
                stages = _read_materialize_stage_map(str(self.file_path.parent))
                return (self.name, None, method_name) not in stages and not any(
                    (self.name, w, method_name) in stages for w in stage_scope)
            except Exception:
                return False  # unknown producer: do not add schema authority

        def recover_covered_tanzania_shocks(cached, evidence):
            """Answer directly from requested local stock Waves; never publish."""
            from .local_tools import _dvc_cache_path

            coverage = set(evidence.coverage)
            if (evidence.frame is not cached or evidence.generation is None
                    or not evidence.receipts_valid or not requested_wave_set < coverage
                    or not evidence.proved <= coverage or requested_wave_set <= evidence.proved):
                return None
            # Scope both assembly and the producer. Stock shocks have no
            # related-table join that could start a sibling materialization.
            registry = self.file_path / '_' / 'data_scheme.yml'
            stock = Path(str(files('lsms_library') / 'countries' / 'Tanzania' / '_' / registry.name))
            expected_registry = cached_file_hash(stock)

            def authority():
                return (expected_registry is not None and not registry.is_symlink()
                        and cached_file_hash(registry) == expected_registry
                        and tuple(_declared_index_levels(scheme_entry)) == ('t', 'i', 'Shock')
                        and ordinary_schema_no_stage('shocks', evidence.coverage))

            if not authority():
                return None
            owners = {}
            for visit in waves:
                wave = self[visit]
                getter = getattr(wave, 'shocks', None)
                source = _tanzania_local_shock_operand(wave, getter)
                if source is None:
                    return None
                tier = source_tier(source)
                if tier != 'local' and (tier != 'dvc' or _dvc_cache_path(source, _require_md5=True) is None):
                    return None
                owners[visit] = wave, getter

            key = (self.name, 'shocks')
            ledgers = (_GRAIN_LEDGER, _BUILD_DROP_LEDGER, _DATETIME_LEDGER)
            incumbent_reports = [ledger.pop(key, None) for ledger in ledgers]
            answer = None
            try:
                emitted = {}
                for visit, (wave, getter) in owners.items():
                    result = _recover_local_tanzania_shocks(wave, getter)
                    if result is None:
                        return None  # no partial splice or legacy fallback
                    fresh, _ = result
                    normalized, _ = normalize_wave_frame(visit, fresh)
                    if not normalized.empty:
                        emitted[visit] = normalized
                # A wholly empty cold request can try a Country builder.
                # Do not silently replace that established behavior here.
                if not emitted or not authority():
                    return None
                # The opening key came from the same-open Country admission.
                # Do not rehash wider inputs until checking their closing key.
                try:
                    if self._table_cache_hash('shocks', waves) != evidence.generation:
                        return None
                except OSError:
                    return None
                combined = (safe_concat_dataframe_dict(emitted) if len(emitted) > 1
                            else pd.concat(emitted.values(), axis=0, sort=False))
                answer = _enforce_rejected_column_spellings(combined)
                return answer
            finally:
                if answer is None:
                    for ledger, prior in zip(ledgers, incumbent_reports):
                        ledger.pop(key, None)
                        if prior is not None:
                            ledger[key] = prior

        def load_dataframe_with_dvc(method_name):
            """
            Load data using DVC materialize stages. Falls back to load_from_waves if stages are missing.
            """
            cache_path = data_root(self.name) / "var" / f"{method_name}.parquet"
            strict_stage_read_failure = False

            # GH #323: start this table's grain ledger clean.  It is repopulated
            # either by the cold build (the collapse audit) or by replaying the
            # stamp on a warm read -- so `grain_reports()` describes THIS load, and
            # a stale report from an earlier call in the same process can never be
            # re-stamped into a parquet it does not belong to.
            _GRAIN_LEDGER.pop((self.name, method_name), None)
            # GH #675: likewise the dropped-sub-df record this load stamps.
            _BUILD_DROP_LEDGER.pop((self.name, method_name), None)
            # GH #1045: likewise the date-parse report this load stamps.
            _DATETIME_LEDGER.pop((self.name, method_name), None)

            # The v0.8.0 / GH #809 / GH #891 L2-country READ GATE lives in its
            # own method, excluded from the build fingerprint (GH #908): it
            # decides WHETHER to serve the parquet, never what a build writes.
            read_options = {}
            if _food_empty_evidence is not None:
                read_options['_food_empty_evidence'] = _food_empty_evidence
            wave_read = None
            if (type(self) is Country and (self.name, method_name) == ('Tanzania', 'shocks')
                    and not _no_cache() and len(waves) == len(requested_wave_set)
                    and requested_wave_set and requested_wave_set <= _MODERN_TANZANIA_SHOCK_FILES.keys()):
                wave_read = _wave_column_schema.CountryWaveReadEvidence()
                read_options['_wave_read_evidence'] = wave_read
            cached_df, covered, miss_reason = (recovery_miss if recovery_miss is not None
                else self._read_l2_country_cache(method_name, cache_path, waves, **read_options))
            if miss_reason is None:
                if wave_read is not None:
                    recovered = recover_covered_tanzania_shocks(cached_df, wave_read)
                    if recovered is not None:
                        return recovered
                return cached_df
            # A coverage-short or bypassed cache may hold valid other-wave
            # rows.  Return proven absence BEFORE the union/rebuild/write
            # descent, so an empty subset cannot replace those rows or shrink
            # their coverage manifest (GH #1099).
            empty = absent_subset_frame()
            if empty is not None:
                return empty
            # GH #891: single-wave and all-wave requests share this one path, so
            # the cache carries a manifest of the waves it was BUILT from and is
            # served only to a request it covers.  On a miss we rebuild the
            # UNION of what was asked for and what the cache already had --
            # coverage then only ever grows (bounded by self.waves), so each
            # wave is built at most once and alternating subsets converge.
            # Rebuilding just the requested waves would shrink coverage to each
            # request in turn and reproduce the reported thrash for alternating
            # DISTINCT subsets.  Union even when the parquet is STALE: its data
            # is out of date but its COVERAGE is still the right thing to
            # rebuild, or a one-wave request against a stale all-waves cache
            # would shrink coverage and make the next all-waves request rebuild
            # again -- the thrash, one step removed.
            #
            # Under LSMS_NO_CACHE the manifest is not consulted (covered is
            # None) and this stays the requested set: that lever means "rebuild
            # what I asked for", and silently building the country's other waves
            # would be a surprising cost on a debugging path.  It can shrink a
            # warm parquet's coverage, which the next ordinary request then
            # rebuilds once -- accepted, and bounded to that one rebuild.
            #
            # Computed HERE, in the fingerprinted closure, not in the excluded
            # gate (GH #908): the union's order is the build's cross-wave concat
            # order, so it is content, not mechanism.
            # Conversion's Date dependency describes only the monetary rows.
            # A covered warm hit above remains the usual scoped Country read.
            # A miss must not read cached-only Date waves on this lookup or
            # overwrite their coverage when returning the narrow answer.
            scoped_date_lookup = (method_name == 'interview_date'
                                  and _CONVERSION_DATE_LOOKUP.get() is self)
            keep_date_incumbent = (scoped_date_lookup and covered is not None
                                   and not set(map(str, covered)) <= requested_wave_set)
            build_waves = (list(waves) if covered is None or scoped_date_lookup
                           else self._union_waves(waves, covered))
            if (malawi_ordinary_month and malawi_month_wave in build_waves
                    and not _malawi_crop_month_owner(self[malawi_month_wave])):
                if malawi_month_selected:
                    raise DatetimeParseError(
                        "Malawi/crop_production/2016-17: strict MONTH needs the physical Wave, not a stage.")
                build_waves = [w for w in build_waves if w != malawi_month_wave]

            # A declared sibling can change after the producer consumed it
            # but before the parent stamps its output. Never stamp the new
            # hash on values built against the old declared inputs.
            has_declared_dependencies = method_name in self._country_cache_dependencies
            started_hash = (self._table_cache_hash(method_name, build_waves)
                            if has_declared_dependencies else None)

            def publication_hash():
                current = self._table_cache_hash(method_name, build_waves)
                if started_hash is None:
                    return current
                if current != started_hash:
                    raise RuntimeError(
                        f"{self.name}/{method_name}: declared inputs changed "
                        "during the default build; refusing to publish its cache"
                    )
                return started_hash
            withdraw_unwired = self._report_rebuild(
                method_name, miss_reason, build_waves, cache_path)

            # GH #866: everything below is the rebuild descent, so we have
            # already decided not to serve `cache_path` -- it graded STALE, or
            # fresh-but-coverage-short, or LSMS_NO_CACHE skipped the gate
            # entirely, or it is absent, or it would not read. The fallback
            # must not publish the rejected file as rebuilt.
            #
            # Limit eviction to a full-union request. A strict union can be
            # stale or coverage-short, or LSMS_NO_CACHE can bypass even a
            # fresh full-country cache. The strict-subset fallback keeps
            # an unchanged target available without certifying it (#1288).
            evict_country_cache = (
                {str(w) for w in build_waves} >= {str(w) for w in self.waves}
            )

            ordinary_started_hash = None
            ordinary_started = False
            local_shock_recovery = frozenset()

            def no_schema_stage_in_build():
                return not stage_owned and ordinary_schema_no_stage(method_name, build_waves)

            def no_cache_schema_scope():
                return _no_cache() and no_schema_stage_in_build()

            def load_ordinary_waves():
                nonlocal ordinary_started, ordinary_started_hash, started_hash, local_shock_recovery
                contract = self._owned_wave_contract(method_name) if not stage_owned else None
                if contract:
                    try:
                        # #1829 checks requests. The actual union can contain
                        # a cached-only visit with its own configured stage.
                        if any(self._resolve_materialize_stages(method_name, [w])
                               for w in dict.fromkeys(build_waves)):
                            contract = None
                    except Exception:
                        contract = None  # unknown stage inventory is not authority
                # Losing final ownership eligibility cannot move the opening
                # key of earlier owned bytes that the legacy handoff may read.
                early = _OWNED_WAVE_SCOPE.get()
                if (early is not None and (early.country is not self or early.table != method_name
                                           or not any(p.is_file() for p in early.retained))):
                    early = None
                if not ordinary_started:
                    # Keep the first observed generation across manual retry.
                    # #1829's admitted retained bytes were already produced
                    # before the ordinary Wave descent, under its earlier key.
                    if early is not None:
                        ordinary_started_hash = early.opening_key
                        if has_declared_dependencies:
                            started_hash = early.opening_key
                    else:
                        ordinary_started_hash = (
                            started_hash if has_declared_dependencies
                            else self._table_cache_hash(method_name, build_waves)
                        )
                    ordinary_started = True
                local_shock_recovery = frozenset()
                if (not _no_cache() and ordinary_started_hash is not None
                        and (self.name, method_name) == ('Tanzania', 'shocks')):
                    selected_modern = frozenset(waves) & _MODERN_TANZANIA_SHOCK_FILES.keys()
                    if selected_modern and no_schema_stage_in_build():
                        local_shock_recovery = selected_modern
                # Preallocate the shared-slot directories in the calling
                # process. #797 keeps each folder's logical siblings in one
                # worker; the parent retains and cleans the slot after join.
                with ExitStack() as held:
                    scope = None
                    if contract and ordinary_started_hash is not None:
                        scope = _OwnedWaveScope(
                            self, method_name, ordinary_started_hash, *contract,
                            dict(early.retained) if early else {},
                            artifacts=dict(early.artifacts) if early else {},
                        )
                        scope.hold_shared_slots(build_waves, held)
                    token = _OWNED_WAVE_SCOPE.set(scope)
                    try:
                        return load_from_waves(build_waves, evict_country_cache=evict_country_cache,
                                               _with_coverage=True,
                                               _observe_no_cache_schema=(ordinary_started_hash is not None
                                                                         and no_cache_schema_scope()),
                                               _recover_local_shocks=local_shock_recovery,
                                               _withdraw_unwired=withdraw_unwired)
                    finally:
                        _OWNED_WAVE_SCOPE.reset(token)

            def ordinary_publication_hash():
                if started_hash is not None:
                    # Retain the earlier opted-in sibling guard and error.
                    return publication_hash()
                if ordinary_started_hash is None:
                    raise CountryInputGenerationError(
                        f"{self.name}/{method_name}: no starting inputs fingerprint "
                        "for the ordinary Country build; refusing to publish its cache")
                if self._table_cache_hash(method_name, build_waves) != ordinary_started_hash:
                    raise CountryInputGenerationError(
                        f"{self.name}/{method_name}: inputs changed during the ordinary Country build; "
                        "refusing to publish its cache")
                return ordinary_started_hash

            def serve_ordinary_waves(*, manual=False):
                # Publish just the proved coverage first. A retry for a good
                # subset can use it even if this request has lost a wave.
                built = load_ordinary_waves()
                frame = finish_ordinary_waves(*built, manual=manual)
                return require_requested_waves(frame, built[1])

            def finish_ordinary_waves(df, completed_waves, direct_empty, provenance, wave_schema, *, manual=False):
                # Do not promote a configured stage, any dropped build, or a
                # legacy/opaque Wave hit into positive direct-source proof.
                receipt = None
                build_drops = _stampable_build_drops(self.name, method_name)
                if direct_empty and not build_drops:
                    try:
                        has_stage = any(self._resolve_materialize_stages(method_name, [w])
                                        for w in build_waves)
                    except Exception:
                        has_stage = True  # unknown producer: retain ordinary behavior
                    if not has_stage:
                        # Public requests preserve duplicates. This receipt is
                        # a set of producer-owned labels, not ordered coverage.
                        receipt = list(dict.fromkeys(direct_empty))
                if _is_constructed_empty(df):
                    if provenance is _OrdinaryCountryProducer.OWNED_WAVE_LEAVES:
                        ordinary_publication_hash()
                    if (_food_empty_evidence is not None and receipt
                            and _food_empty_evidence.requested <= set(receipt)):
                        if _no_cache():
                            # The independent food witness may have no Wave snapshot.
                            ordinary_publication_hash()
                        _food_empty_evidence.frame = df
                    return df  # the constructed all-zero result is never stamped
                if isinstance(df, pd.DataFrame):
                    df = _enforce_rejected_column_spellings(df)
                    if completed_waves is None:
                        return self._restrict_to_waves(df, waves)
                    if keep_date_incumbent:
                        ordinary_publication_hash()
                        return self._restrict_to_waves(df, waves)
                    cache_path.parent.mkdir(parents=True, exist_ok=True)
                    publication_hash_for_scope = ordinary_publication_hash
                    if provenance is _OrdinaryCountryProducer.OWNED_WITH_PHYSICAL_ABSENCES:
                        def verify_owned_absence_scope():
                            key = ordinary_publication_hash()
                            if not self._owned_mixed_wave_absences(method_name, build_waves):
                                if self.name == 'Tanzania':
                                    detail = 'crop alias' if method_name == 'crop_production' else 'UPD alias'
                                else:
                                    detail = 'ECVMA physical'
                                raise CountryInputGenerationError(
                                    f"{self.name}/{method_name}: {detail} absence changed "
                                    "during the ordinary build; refusing to publish its cache")
                            return key
                        publication_hash_for_scope = verify_owned_absence_scope
                    checked_hash = publication_hash_for_scope()
                    options = {}
                    if receipt:
                        options['_food_acquired_direct_empty_waves'] = receipt
                    wave_columns, empty_columns, absent = wave_schema or ({}, {}, set())
                    if (not build_drops and not stage_owned
                            and (not local_shock_recovery or no_schema_stage_in_build())
                            and (not _no_cache() or ((wave_columns or empty_columns)
                                                    and no_cache_schema_scope()))):
                        if wave_columns:
                            options['_country_wave_columns'] = wave_columns
                        if (absent and wave_columns
                                and provenance is _OrdinaryCountryProducer.YAML_WAVES
                                and (wave_columns.keys() | empty_columns.keys() | absent)
                                    == set(map(str, build_waves))
                                and self._ordinary_schema_absence_scope(method_name, build_waves)):
                            options['_country_structurally_absent_waves'] = sorted(absent)
                        if empty_columns:
                            try:
                                has_stage = any(self._resolve_materialize_stages(method_name, [w])
                                                for w in build_waves)
                            except Exception:
                                has_stage = True
                            if not has_stage:
                                # A different Country producer may answer an
                                # empty-only cold request. Prove its structural
                                # absence without a new Make probe on warm reads.
                                cfg = self.file_path / '_'
                                no_builder = not ((cfg / 'Makefile').exists()
                                                  or (cfg / f'{method_name}.py').exists())
                                options['_country_empty_yaml_waves'] = {
                                    'waves': empty_columns, 'no_country_builder': no_builder}
                    publication = None
                    cooperative = (provenance is _OrdinaryCountryProducer.YAML_WAVES
                                   or provenance is _OrdinaryCountryProducer.OWNED_STANDALONE
                                   or provenance is _OrdinaryCountryProducer.OWNED_WAVE_LEAVES
                                   or provenance is _OrdinaryCountryProducer.OWNED_WITH_PHYSICAL_ABSENCES)
                    if cooperative and not stage_owned and not _no_cache():
                        from . import _country_publication as guarded
                        if guarded.supports_cooperative_publication():
                            def promote(candidate, target):
                                nonlocal publication
                                publication = guarded.publish(
                                    candidate, target, admission=guarded.Generation(checked_hash),
                                    current_hash=publication_hash_for_scope,
                                    completed_waves=completed_waves, declared_waves=self.waves)
                            options['_publish_prepared_country'] = promote
                    to_parquet(df, cache_path,
                               cache_hash=checked_hash,
                               grain_audit=_GRAIN_LEDGER.get((self.name, method_name)),
                               cache_waves=completed_waves,
                               datetime_audit=_DATETIME_LEDGER.get((self.name, method_name)),
                               build_drops=build_drops, **options)
                    if publication in (None, 'published'):
                        _mark_degraded_written((self.name, method_name), build_drops)
                    if publication in ('kept', 'unavailable'):
                        logger.debug(f"Country cache publication {publication}: {method_name} at {cache_path}")
                    elif manual:
                        logger.debug(f"v0.7.0 cache write (DVC fallback): {method_name} to {cache_path}")
                    else:
                        logger.debug(f"Writing {method_name} to cache {cache_path}")
                    df = self._restrict_to_waves(df, waves)
                    empty_receipt = options.get('_country_empty_yaml_waves')
                    if '_country_wave_columns' in options or empty_receipt:
                        empty, no_builder = _wave_column_schema.restore_empty(empty_receipt)
                        df = self._select_ordinary_wave_columns(
                            method_name, df, waves, completed_waves, wave_columns,
                            empty=empty, no_builder=no_builder,
                            absent=frozenset(options.get('_country_structurally_absent_waves', ())))
                    if (_food_empty_evidence is not None and receipt
                            and _food_empty_evidence.requested <= set(receipt)
                            and _typed_food_acquired_empty(df, scheme_entry)):
                        _food_empty_evidence.frame = df
                return df

            dvc_root = self.file_path.parent
            stage_owned = False

            repo: Repo | None = None
            try:
                with _working_directory(dvc_root):
                    repo = Repo(str(dvc_root))

                    # A failed stage inventory is not proof of ordinary ownership.
                    stage_owned = True
                    stage_infos = self._resolve_materialize_stages(method_name, build_waves)
                    stage_owned = bool(stage_infos)
                    if malawi_month_selected and (stage_owned or self._resolve_materialize_stages(
                            method_name, [malawi_month_wave])):
                        raise DatetimeParseError(
                            "Malawi/crop_production/2016-17: strict MONTH cannot use a configured Country stage.")
                    if eth_ordinary_month and stage_owned:
                        raise DatetimeParseError(
                            "Ethiopia/crop_production: strict MONTH cannot use a configured Country stage.")
                    if not stage_infos:
                        # GH #891: build the union, cache the union (stamped with
                        # its coverage), return only what was asked for.
                        return serve_ordinary_waves()

                    deduped_infos: list[StageInfo] = []
                    seen_refs: set[str] = set()
                    for info in stage_infos:
                        if info.stage_ref in seen_refs:
                            continue
                        seen_refs.add(info.stage_ref)
                        deduped_infos.append(info)
                    stage_infos = deduped_infos

                    rejected_country_output = output_identity(cache_path)
                    initial_stage_outputs = {info.stage_ref: output_identity(info.output_path)
                                             for info in stage_infos}
                    loaded_by_ref = {}
                    attempted_refs = set()
                    recovery_attempted_refs = set()
                    unreadable_refs = {}
                    rejected_stage_outputs = {}
                    stage_frame_cache = {}

                    def stage_owns_outputs(info):
                        """Recovery authority, not a replacement for DVC validation.

                        force removes ALL outs. Unknown/nonlocal/source/frozen
                        outputs retain their old strict read route.
                        """
                        stage = loaded_by_ref.get(info.stage_ref)
                        lexical = getattr(info, 'lexical_output_path', None)
                        if (stage is None or lexical is None or not getattr(stage, 'cmd', None)
                                or getattr(stage, 'frozen', None) is not False
                                or getattr(stage, 'is_import', None) is not False
                                or info.country != self.name or info.table != method_name):
                            return False
                        root = data_root().absolute()
                        tables = set(self.data_scheme) - JSON_CACHE_METHODS
                        folders = set(map(str, self.waves)) | set(map(str, self.wave_folder_map.values()))
                        outputs = getattr(stage, 'outs', ())
                        if not outputs:
                            return False
                        paths = []
                        output_tables = set()
                        for out in outputs:
                            if getattr(getattr(out, 'fs', None), 'protocol', None) != 'local':
                                return False
                            path = Path(os.path.abspath(out.fs_path))
                            if any(other.stage_ref != info.stage_ref and other.output_path == path.resolve()
                                   for other in stage_infos):
                                return False  # one force cannot borrow another selected stage's proof
                            try:
                                relative = path.relative_to(root)
                            except ValueError:
                                return False
                            parts = relative.parts
                            if (not parts or parts[0] != self.name or path.stem not in tables
                                    or path.suffix != '.parquet'
                                    or not ((len(parts) == 3 and parts[1] == 'var')
                                            or (len(parts) == 4 and parts[2] == '_'
                                                and parts[1] in folders))
                                    or path.is_symlink()
                                    or path.resolve() != root.resolve() / relative
                                    or path.resolve().is_relative_to(countries_root().resolve())
                                    or (path.exists() and path.stat().st_nlink > 1)):
                                return False
                            source = self.file_path / relative.relative_to(self.name)
                            if (any(p.with_name(p.name + '.dvc').exists()
                                    or p.with_name(p.name + '.dvc').is_symlink()
                                    for p in (path, source))
                                    or (source.exists() and path.exists() and path.samefile(source))):
                                return False
                            paths.append(path)
                            output_tables.add(path.stem)
                        # The Make closure omits already-hashed inputs. Request
                        # its complete source set, and keep explicit YAML files
                        # even when their names resemble a managed cache.
                        try:
                            _, raw_sources = self._make_declared_inputs(
                                method_name, _extra_tables=output_tables - {method_name},
                                _with_sources=True)
                        except RuntimeError:
                            # The finite Make ownership proof can be unknown
                            # (e.g. an unverifiable Other hash). Retain the
                            # original strict reader; this is not a cache miss.
                            return False
                        raw_sources = set(raw_sources)
                        for table in output_tables:
                            for wave in self.waves:
                                owner = self[wave]
                                block = owner.resources.get(table)
                                if block:
                                    raw_sources.update(
                                        Path(os.path.normpath(owner.file_path / 'Data' / ref))
                                        for ref in _collect_file_paths_from_block(block))
                        declared = set()
                        for source in raw_sources:
                            declared.update((source.absolute(), source.resolve()))
                            try:
                                projected = root / self.name / source.relative_to(self.file_path)
                            except ValueError:
                                continue
                            declared.update((projected.absolute(), projected.resolve()))
                        if any(path in declared or path.resolve() in declared for path in paths):
                            return False
                        return (Path(lexical).absolute() in paths
                                and Path(lexical).resolve() == info.output_path)

                    def all_output_identities(info):
                        return tuple((os.path.abspath(out.fs_path),
                                      output_identity(Path(out.fs_path)))
                                     for out in loaded_by_ref[info.stage_ref].outs)

                    def collect_stage_outputs(stage_list, proven_stage_refs):
                        nonlocal strict_stage_read_failure
                        stage_results: dict[str, pd.DataFrame] = {}
                        readable_refs = set()
                        for stage in stage_list:
                            if stage.fmt != "parquet":
                                raise ValueError(f"Unsupported format {stage.fmt} for {method_name}")
                            output_path = stage.output_path
                            if output_path.exists():
                                # A stage may name the country cache itself.
                                # The read gate rejected that file; clean DVC
                                # status cannot certify it through another
                                # path. A newly written/replaced stage output
                                # retains the producer's ordinary authority.
                                if (output_path == cache_path
                                        and output_identity(output_path) == rejected_country_output):
                                    continue
                                if (output_path in rejected_stage_outputs
                                        and output_identity(output_path) == rejected_stage_outputs[output_path]):
                                    continue
                                cached = stage_frame_cache.get(stage.stage_ref)
                                if (cached is not None and stage.stage_ref not in attempted_refs
                                        and output_identity(output_path) == cached[0]):
                                    stage_results[stage.wave or "ALL"] = cached[1]
                                    readable_refs.add(stage.stage_ref)
                                    continue  # preserve one read/audit for an unchanged clean sibling
                                recoverable = (stage.stage_ref not in attempted_refs
                                               and initial_stage_outputs[stage.stage_ref] is not None
                                               and output_identity(output_path) == initial_stage_outputs[stage.stage_ref]
                                               and stage_owns_outputs(stage))
                                try:
                                    if recoverable:
                                        admitted_outputs = all_output_identities(stage)
                                        df_wave, error, observed = _read_managed_parquet_cache(
                                            output_path, check_null=True, engine='pyarrow')
                                        if error is not None:
                                            identity = (observed.st_dev, observed.st_ino, observed.st_size,
                                                        observed.st_mtime_ns, observed.st_ctime_ns)
                                            if (observed.st_nlink > 1 or not stage_owns_outputs(stage)
                                                    or output_identity(output_path) != identity
                                                    or all_output_identities(stage) != admitted_outputs):
                                                raise error
                                            unreadable_refs[stage.stage_ref] = (identity, error, admitted_outputs)
                                            rejected_stage_outputs[output_path] = identity
                                            proven_stage_refs.discard(stage.stage_ref)
                                            continue
                                    else:
                                        df_wave = get_dataframe(output_path)
                                    df_wave = map_index(df_wave)
                                    df_wave = self._augment_index_from_related_tables(
                                        df_wave, scheme_entry, stage.wave)
                                    df_wave = _normalize_dataframe_index(
                                        df_wave, scheme_entry, stage.wave, method_name, country=self.name)
                                except BaseException:
                                    if recoverable or stage.stage_ref in recovery_attempted_refs:
                                        strict_stage_read_failure = True
                                    raise
                                stage_results[stage.wave or "ALL"] = df_wave
                                readable_refs.add(stage.stage_ref)
                                stage_frame_cache[stage.stage_ref] = (output_identity(output_path), df_wave)
                        # The retired stage route is a different producer from
                        # load_from_waves. An existing output after a failed
                        # reproduce is available data under its legacy fallback
                        # policy, but is not proof of completed coverage (#1590).
                        completed_refs = readable_refs & proven_stage_refs
                        completed_waves = []
                        for w in build_waves:
                            relevant = [s for s in stage_list if s.wave is None or s.wave == w]
                            if relevant:
                                complete = all(s.stage_ref in completed_refs for s in relevant)
                            else:
                                complete = method_name not in self[w].data_scheme
                            if complete:
                                completed_waves.append(w)
                        return stage_results, completed_waves

                    def consolidate_stage_outputs(stage_results: dict[str, pd.DataFrame],
                                                  completed_waves) -> pd.DataFrame | None:
                        if not stage_results:
                            return None
                        non_empty_df = {k: v for k, v in stage_results.items() if not v.empty}
                        if not non_empty_df:
                            combined_df = pd.concat(stage_results.values(), axis=0, sort=False)
                        elif len(non_empty_df) > 1:
                            combined_df = safe_concat_dataframe_dict(non_empty_df)
                        else:
                            combined_df = next(iter(non_empty_df.values()))
                        combined_df = _enforce_rejected_column_spellings(combined_df)
                        if keep_date_incumbent:
                            publication_hash()
                            return self._restrict_to_waves(combined_df, waves)
                        cache_path.parent.mkdir(parents=True, exist_ok=True)
                        build_drops = _stampable_build_drops(self.name, method_name)
                        to_parquet(combined_df, cache_path,
                                   cache_hash=publication_hash(),
                                   grain_audit=_GRAIN_LEDGER.get((self.name, method_name)),
                                   cache_waves=completed_waves,
                                   datetime_audit=_DATETIME_LEDGER.get((self.name, method_name)),
                                   build_drops=build_drops)
                        _mark_degraded_written((self.name, method_name), build_drops)
                        logger.debug(f"Writing {method_name} to cache {cache_path}")
                        # GH #891: cache the union, serve the request.
                        return self._restrict_to_waves(combined_df, waves)

                    def _load_stage(stage_ref: str):
                        file_part, stage_name = stage_ref.split(":", 1)
                        return repo.stage.load_one(file_part, stage_name)

                    loaded_stages = []
                    dirty = True
                    proven_stage_refs = set()
                    try:
                        for info in stage_infos:
                            stage = _load_stage(info.stage_ref)
                            loaded_stages.append(stage)
                            loaded_by_ref[info.stage_ref] = stage
                        with repo.lock, _redirect_stdout_to_stderr():
                            stage_status = [
                                stage.status(check_updates=False)
                                for stage in loaded_stages
                            ]
                        dirty = any(stage_status)
                        proven_stage_refs = {
                            info.stage_ref for info, status in zip(stage_infos, stage_status)
                            if not status
                        }
                    except (OSError, ValueError, KeyError) as status_error:
                        warnings.warn(
                            f"DVC status failed for {method_name}: {status_error!r}. Assuming dirty outputs."
                        )
                        dirty = True

                    # This country cache already failed the hash/coverage/
                    # degraded gate above. Clean DVC statuses can certify the
                    # stage outputs below, never override that rejected read
                    # with an old aggregate (GH #1590).

                    stage_outputs: dict[str, pd.DataFrame] | None = None
                    stage_coverage = []
                    recovery_only = False
                    if not dirty:
                        stage_outputs, stage_coverage = collect_stage_outputs(
                            stage_infos, proven_stage_refs)
                        if unreadable_refs:
                            dirty = True
                            recovery_only = True
                        elif not stage_outputs:
                            dirty = True

                    if dirty:
                        stage_iter = loaded_stages or [_load_stage(info.stage_ref) for info in stage_infos]
                        fallback_to_waves = False
                        with repo.lock, _redirect_stdout_to_stderr():
                            for info, stage in zip(stage_infos, stage_iter):
                                force = info.stage_ref in unreadable_refs
                                if recovery_only and not force:
                                    continue
                                if force:
                                    identity, error, admitted_outputs = unreadable_refs[info.stage_ref]
                                    if (not stage_owns_outputs(info)
                                            or output_identity(info.output_path) != identity
                                            or all_output_identities(info) != admitted_outputs):
                                        strict_stage_read_failure = True
                                        raise error
                                    warnings.warn(
                                        f'Unreadable managed stage cache {info.output_path} '
                                        f'({error!r}); rebuilding once through {info.stage_ref}',
                                        UserWarning, stacklevel=3)
                                    recovery_attempted_refs.add(info.stage_ref)
                                attempted_refs.add(info.stage_ref)
                                proven_stage_refs.discard(info.stage_ref)
                                try:
                                    if force:
                                        # This is a fresh recovery producer, not
                                        # the ordinary dirty-stage legacy route.
                                        # Its error must not start another owner.
                                        strict_stage_read_failure = True
                                        stage.reproduce(force=True)
                                    else:
                                        stage.reproduce()
                                    proven_stage_refs.add(info.stage_ref)
                                except (OSError, ValueError, RuntimeError) as reproduce_error:
                                    if force:
                                        raise
                                    warnings.warn(f"DVC reproduce failed for {stage.addressing}: {reproduce_error!r}. Falling back to legacy loaders.")
                                    stage_outputs, stage_coverage = collect_stage_outputs(
                                        stage_infos, proven_stage_refs)
                                    combined_outputs = consolidate_stage_outputs(
                                        stage_outputs, stage_coverage)
                                    if combined_outputs is not None:
                                        return require_requested_waves(
                                            combined_outputs, stage_coverage)
                                    fallback_to_waves = True
                                    break

                        if not fallback_to_waves:
                            stage_outputs, stage_coverage = collect_stage_outputs(
                                stage_infos, proven_stage_refs)
                        if not stage_outputs and any(info.output_path == cache_path for info in stage_infos):
                            fallback_to_waves = True
                        if fallback_to_waves:
                            return load_from_waves(waves, evict_country_cache=evict_country_cache,
                                                   _withdraw_unwired=withdraw_unwired)
                        if not stage_outputs:
                            require_requested_waves(None, stage_coverage)
                            raise KeyError(f"No data produced for {method_name} via DVC.")

                    single_stage = (
                        len(stage_infos) == 1
                        and stage_infos[0].wave is None
                        and stage_infos[0].output_path == cache_path
                    )
                    if single_stage:
                        # GH #891: a single stage whose output IS cache_path --
                        # restrict to the request like every other serve path.
                        return self._restrict_to_waves(
                            next(iter(stage_outputs.values())), waves)

                    combined_outputs = consolidate_stage_outputs(stage_outputs, stage_coverage)
                    if combined_outputs is None:
                        require_requested_waves(None, stage_coverage)
                        raise KeyError(f"No data produced for {method_name} via DVC.")
                    return require_requested_waves(combined_outputs, stage_coverage)
            except (DvcException, FileNotFoundError) as e:
                if strict_stage_read_failure:
                    raise  # never turn a new recovery's fresh/postread error into another build
                # GH #920(a): this line is the only signal a pip-install user
                # gets that the call is about to be expensive, so it says WHY
                # the cache was not served and that what follows is a full
                # rebuild from source -- not a cache read under another name.
                # The pre-#920 prefix is kept verbatim so it stays greppable.
                logger.warning(
                    f"DVC unavailable for {method_name}: {e}. Falling back to "
                    f"manual aggregation. Cache miss for {self.name}/{method_name} "
                    f"({miss_reason}), so this is a FULL REBUILD from source of "
                    f"{len(build_waves)} wave(s) ({', '.join(map(str, build_waves))}), "
                    f"not a cache read."
                )
                # v0.7.0: write the rebuild result to cache_path so the
                # next call hits the top-of-function cache read above.
                # Mirrors the `if not stage_infos:` branch that already
                # writes after load_from_waves.  Without this, dvc.yaml
                # countries (Uganda, Senegal, etc.) whose stages fail at
                # reproduce never populate the cache and rebuild from
                # source on every call.
                return serve_ordinary_waves(manual=True)
            finally:
                if repo is not None:
                    repo.close()

        def load_with_dvc_cache(method_name):
            if method_name in JSON_CACHE_METHODS:
                return load_json_cache(method_name)
            return load_dataframe_with_dvc(method_name)

        df: Any = None
        # Select build backend: "dvc" (default) validates caches via DVC,
        # "make" bypasses DVC and builds directly with Make/wave loaders.
        build_backend = os.getenv('LSMS_BUILD_BACKEND', 'dvc').lower()
        use_dvc = build_backend == 'dvc'
        prefer_make_backend = materialize_backend == "make"
        resources = self.resources
        data_scheme = resources.get('Data Scheme') if isinstance(resources, dict) else {}
        has_data_scheme_entry = isinstance(data_scheme, dict) and data_scheme.get(method_name) is not None

        def finish_frame(frame):
            successful_empty = _is_constructed_empty(frame)
            finalized = self._finalize_result(frame, scheme_entry, method_name, currency=currency)
            is_script_path = self._is_script_path(method_name, materialize_backend, waves)
            self._assert_built_required_columns(
                finalized, method_name, scheme_entry, is_script_path,
                successful_empty=successful_empty)
            return finalized

        def fresh_make_country(*, require_existing_niger_month=False):
            # GH1288 repair ledger §4: valid reuse or an isolated productive
            # build, never exit0/existence/mtime as evidence of current inputs.
            cache = data_root(self.name) / 'var' / f'{method_name}.parquet'
            # As at the existing country gate, reports describe THIS load,
            # not a previous load in this process. No other table is cleared.
            _GRAIN_LEDGER.pop((self.name, method_name), None)
            _BUILD_DROP_LEDGER.pop((self.name, method_name), None)
            _DATETIME_LEDGER.pop((self.name, method_name), None)
            # A cheap invocation-local race check, NOT freshness evidence:
            # reuse below still requires current declared hashes + coverage.
            cache_before = output_identity(cache)
            expected = self._table_cache_hash(method_name, self.waves)
            if mali_crop_month_make_inputs is not None and expected != mali_crop_month_opening_key:
                raise DatetimeParseError("Mali/crop_production: prepared Make inputs changed at admission.")
            if ethiopia_crop_month_make_inputs is not None and expected != ethiopia_crop_month_opening_key:
                raise DatetimeParseError("Ethiopia/crop_production: prepared Make inputs changed at admission.")
            recorded_inputs, record_present = read_parquet_make_inputs(cache, _with_presence=True)
            extra = recorded_inputs['tables'] if recorded_inputs is not None else ()
            registry = (self.resources or {}).get('Data Scheme') or {}
            known_record = set(extra) <= set(registry) - JSON_CACHE_METHODS
            declared_inputs = self._make_declared_inputs(
                method_name, _extra_tables=extra if known_record else ())
            proof_ok = (known_record and (recorded_inputs == declared_inputs
                        or (not record_present
                            and declared_inputs == {'tables': {}, 'sources': {}})))
            miss_reason = (recovery_miss[2] if recovery_miss is not None
                           else 'STALE: declared Make input evidence is missing or changed')
            w5_schema_owner = (nigeria_date_make_inputs is not None and _date_strict()
                               and _nigeria_w5_date_shape_owner(self, nigeria_date_make_inputs))
            if recovery_miss is None and expected is not None and (proof_ok or cache_freshness(cache, expected) != 'fresh'):
                read_options = {}
                if w5_schema_owner:
                    read_options["_nigeria_w5_date_columns"] = True
                if mali_crop_month_make_inputs is not None:
                    read_options["_mali_prepared_crop_months"] = True
                if ethiopia_crop_month_make_inputs is not None:
                    read_options["_ethiopia_prepared_crop_months"] = True
                reused, _, miss_reason = self._read_l2_country_cache(
                    method_name, cache, waves, **read_options)
                if reused is not None:
                    if (self._table_cache_hash(method_name, self.waves) != expected
                            or self._make_declared_inputs(method_name, _extra_tables=extra) != declared_inputs
                            or output_identity(cache) != cache_before):
                        raise RuntimeError(f'{self.name}/{method_name}: inputs changed during Make reuse')
                    return finish_frame(reused.copy(deep=True))

            if require_existing_niger_month:
                raise DatetimeParseError(
                    "Niger/crop_production/2014-15: strict Make needs a current "
                    "verified MONTH report or the reviewed prepared-Wave route."
                )

            if expected is None:
                raise RuntimeError(f'{self.name}/{method_name}: cannot establish '
                                   'declared Make inputs; refusing unverified output')

            stack = json.loads(os.environ.get('LSMS_MAKE_BUILD_STACK', '[]'))
            key = [self.name, method_name]
            if key in stack:
                raise RuntimeError(f'{self.name}/{method_name}: cyclic managed Make prerequisites')
            self._report_rebuild(method_name, miss_reason, list(self.waves), cache)
            # Keep the runner's existing best-effort acquisition/cache warming
            # in the normal data root, before private copies are made. Otherwise
            # newly fetched L1 blobs would live only in a disposable transaction.
            # This reuses the sanctioned helper; no acquisition override or new
            # raw-source reader is introduced.
            try:
                from .local_tools import _warm_dvc_cache_for_feature
                for table in [method_name, *self._make_declared_inputs(method_name)['tables']]:
                    _warm_dvc_cache_for_feature(self, table)
            except DVCMetadataCompatibilityError:
                raise
            except Exception:
                pass  # unchanged best-effort policy; producer reads are authoritative
            root_options = ({"_fresh_selected_waves": True}
                            if (mali_crop_month_make_inputs is not None
                                or ethiopia_crop_month_make_inputs is not None) else {})
            with self._make_build_root(method_name, **root_options) as (
                    root, expected, verify, others, declared_inputs):
                if mali_crop_month_make_inputs is not None and expected != mali_crop_month_opening_key:
                    raise DatetimeParseError("Mali/crop_production: prepared Make inputs changed before build.")
                if ethiopia_crop_month_make_inputs is not None and expected != ethiopia_crop_month_opening_key:
                    raise DatetimeParseError("Ethiopia/crop_production: prepared Make inputs changed before build.")
                raw_inputs = private_raw_inputs(root, declared_inputs['tables'])
                verify()
                # A hashless OTHER is unproven, not proved stale. For literal
                # registered dependencies, try its actual builder/API privately
                # rather than copying old bytes or declaring it unavailable.
                for table in dict.fromkeys(others.values()):
                    relative_needed = [p for p, owner in others.items() if owner == table]
                    needed = [root / p for p in relative_needed]
                    if any(p.is_symlink() or not p.resolve().is_relative_to(root.resolve())
                           for p in needed):
                        raise RuntimeError(f'{self.name}/{method_name}: unsafe Other Make prerequisite {table}')
                    ready = [inspect_private_input(root, relative, table, raw_inputs, verify)
                             for relative in relative_needed]
                    if all(ready):
                        continue
                    country_input = Path(self.name) / 'var' / f'{table}.parquet' in relative_needed
                    wave_inputs = [str(p) for p in relative_needed if p.parent.name == '_']
                    env = _script_subprocess_env(self.file_path.parent)
                    env.update(LSMS_DATA_DIR=str(root), LSMS_DATA_ROOT=str(root),
                               VAR_DIR=str(root / self.name / 'var'),
                               LSMS_COUNTRIES_ROOT=str(self.file_path.parent),
                               LSMS_MAKE_BUILD_STACK=json.dumps(stack + [key]))
                    code = (
                        'import json, sys; from lsms_library.country import Country; '
                        'Country(sys.argv[1], preload_panel_ids=False)'
                        '._materialize_make_other(sys.argv[2], json.loads(sys.argv[3]), '
                        'country_input=json.loads(sys.argv[4]))')
                    subprocess.run([sys.executable, '-c', code, self.name, table,
                                    json.dumps(wave_inputs), json.dumps(country_input)],
                                   cwd=self.file_path, env=env, check=True)
                    # A wave-only prerequisite needs its physical producer,
                    # not an unrelated all-country cache as a surrogate.
                    built = root / self.name / 'var' / f'{table}.parquet'
                    table_hash = self._table_cache_hash(table, self.waves)
                    coverage = read_parquet_cache_waves(built)
                    country_verified = (not country_input or (
                        cache_freshness(built, table_hash) == 'fresh'
                        and coverage is not None
                        and set(map(str, self.waves)) <= set(coverage)))
                    if (not all(p.is_file() and not p.is_symlink()
                                and p.resolve() == root.resolve() / p.relative_to(root)
                                for p in needed)
                            or table_hash is None or not country_verified):
                        raise RuntimeError(f'{self.name}/{method_name}: Other '
                                           f'prerequisite {table} did not establish current coverage')
                    for path in needed:
                        get_dataframe(str(path))  # fresh Other outputs are strict
                if (ethiopia_crop_month_make_inputs is not None
                        and any(os.path.lexists(root / rel) for rel in ethiopia_crop_month_make_inputs)):
                    raise DatetimeParseError(
                        "Ethiopia/crop_production: prepared Wave paths must start empty.")
                w5_emission = [] if w5_schema_owner else None
                prepared = prepare_make_waves(root, verify_inputs=verify,
                                              nigeria_w5_columns=w5_emission)
                prepared_hashes = {p: cached_file_hash(p) for p in prepared}
                if mali_crop_month_make_inputs is not None:
                    if any(value is None for value in prepared_hashes.values()):
                        raise DatetimeParseError("Mali/crop_production: unreadable prepared Wave evidence.")
                    mali_dates = _mali_prepared_crop_month_reports(
                        root, prepared, mali_crop_month_make_inputs, requested_wave_set)
                if ethiopia_crop_month_make_inputs is not None:
                    if any(value is None for value in prepared_hashes.values()):
                        raise DatetimeParseError("Ethiopia/crop_production: unreadable prepared Wave evidence.")
                    ethiopia_dates = _ethiopia_prepared_crop_month_reports(
                        root, prepared, ethiopia_crop_month_make_inputs, requested_wave_set)

                verify()
                target = root / self.name / 'var' / f'{method_name}.parquet'
                if not target.resolve().is_relative_to(root.resolve()):
                    raise RuntimeError(f'{self.name}/{method_name}: Make output escaped build root')
                # A grouped wave recipe may have made the country companion.
                # Only the selected PRIVATE output is removed before the actual
                # country build. Live prerequisites remain byte-for-byte intact.
                target.unlink(missing_ok=True)
                prepared_tanzania = False
                if (self.name, method_name) == ('Tanzania', 'livestock'):
                    prepared_tanzania = _tanzania_private_livestock_make(
                        self.file_path, root, prepared, self._make_wave_inputs(method_name))
                elif (self.name, method_name) == ('Tanzania', 'shocks'):
                    prepared_tanzania = _tanzania_private_shocks_make(
                        self.file_path, root, prepared, self._make_wave_inputs(method_name))
                output = run_make_target(method_name, strict_country_make=True,
                                         build_root=root, _path_only=True,
                                         _prepared_tanzania=prepared_tanzania)
                if (output is None or not output.is_file() or output.is_symlink()
                        or not output.resolve().is_relative_to(root.resolve())
                        or ((mali_crop_month_make_inputs is not None
                             or ethiopia_crop_month_make_inputs is not None) and output != target)):
                    raise RuntimeError(f'{self.name}/{method_name}: country Make '
                                       'produced no safe output; refusing stale candidates')
                verify()
                for path, before in prepared_hashes.items():
                    if cached_file_hash(path) != before:
                        raise RuntimeError(f'{self.name}/{method_name}: prepared wave input '
                                           f'changed during country Make build: {path}')

                # Freeze the producer's bytes before validation. No child knows
                # this fresh parent-owned directory; the footer rewrite and
                # promotion operate on the SAME isolated pre-finalize snapshot.
                # A later producer/sibling write cannot substitute other bytes
                # between the DataFrame read and the freshness stamp.
                with tempfile.TemporaryDirectory(prefix='.verified_', dir=root) as verified_dir:
                    candidate = Path(verified_dir) / output.name
                    output_before = cached_file_hash(output)
                    shutil.copy2(output, candidate)
                    if (output_before is None or cached_file_hash(candidate) != output_before
                            or cached_file_hash(output) != output_before):
                        raise RuntimeError(f'{self.name}/{method_name}: Make output changed while snapshotting')
                    frame = get_dataframe(str(candidate))
                    # Collect surviving native AND prepared-wave evidence. A
                    # native concatenator need not know how to stamp reports
                    # filed in separate wave processes. Values/attrs stay raw.
                    def reports(reader):
                        merged = []
                        for path in [*prepared, candidate]:
                            for report in reader(path) or []:
                                if report not in merged:
                                    merged.append(report)
                        return merged or None
                    grain = reports(read_parquet_grain_audit)
                    if nigeria_date_make_inputs is not None and _date_strict():
                        dates = _nigeria_prepared_date_reports(
                            root, prepared, nigeria_date_make_inputs, waves)
                    elif tanzania_crop_make_inputs is not None:
                        dates = _tanzania_prepared_crop_month_reports(
                            root, prepared, tanzania_crop_make_inputs)
                    elif niger_crop_month_make_inputs is not None:
                        dates = _niger_prepared_crop_month_reports(
                            root, prepared, niger_crop_month_make_inputs)
                    elif mali_crop_month_make_inputs is not None:
                        dates = mali_dates
                    elif ethiopia_crop_month_make_inputs is not None:
                        dates = ethiopia_dates
                    else:
                        dates = reports(read_parquet_datetime_audit)
                    drops = reports(read_parquet_build_drops)
                    _replay_grain_audit(self._grain_reports_for_waves(grain, waves),
                                        self.name, method_name)
                    replay_datetime_audit(dates, self.name, method_name, waves=waves)
                    _replay_prepared_missing_codes(self, method_name, [*prepared, candidate],
                                                   waves)
                    _replay_build_drops(drops, self.name, method_name)
                    _warn_degraded_serve(self.name, method_name, drops, candidate)
                    frame = map_index(frame)
                    selected = self._restrict_to_waves(frame.copy(deep=True), waves)
                    w5_path = root / _NIGERIA_W5_DATE_PATH
                    w5_proved = (bool(w5_emission) and not drops
                                 and w5_emission == [output_identity(w5_path)]
                                 and prepared_hashes.get(w5_path) is not None
                                 and _nigeria_w5_date_shape_owner(self, nigeria_date_make_inputs))
                    if w5_proved:
                        selected = _nigeria_w5_select_date_columns(selected, waves)
                    finalized = finish_frame(selected)
                    verify()
                    if cached_file_hash(output) != output_before:
                        raise RuntimeError(f'{self.name}/{method_name}: Make output changed during validation')
                    # Explicit producer coverage includes known unsupported and
                    # successfully empty logical waves, never observed t values.
                    stamp_options = {}
                    if w5_proved:
                        stamp_options["_nigeria_w5_date_columns"] = _nigeria_w5_date_shape_stamp(expected)
                    if mali_crop_month_make_inputs is not None:
                        stamp_options["_mali_prepared_crop_months"] = _mali_crop_month_make_stamp(dates)
                    if ethiopia_crop_month_make_inputs is not None:
                        stamp_options["_ethiopia_prepared_crop_months"] = _ethiopia_crop_month_make_stamp(dates)
                    if not stamp_parquet_hash(candidate, expected, cache_waves=list(self.waves),
                                              make_inputs=declared_inputs, grain_audit=grain,
                                              datetime_audit=dates, build_drops=drops,
                                              **stamp_options):
                        raise RuntimeError(f'{self.name}/{method_name}: cannot stamp '
                                           'verified Make output; refusing promotion')
                    verify()
                    if cached_file_hash(output) != output_before:
                        raise RuntimeError(f'{self.name}/{method_name}: Make output changed before promotion')
                    cache.parent.mkdir(parents=True, exist_ok=True)
                    os.replace(candidate, cache)
                    _mark_degraded_written((self.name, method_name), drops)
                return finalized

        if not use_dvc and method_name in JSON_CACHE_METHODS:
            df = load_json_cache(method_name)
        else:
            try:
                if use_dvc:
                    df = load_with_dvc_cache(method_name)
                elif mali_month_make:
                    mali_crop_month_opening_key = self._table_cache_hash(method_name, self.waves)
                    mali_crop_month_make_inputs = (
                        _mali_crop_month_make_ownership(self) if prefer_make_backend else None)
                    if mali_crop_month_make_inputs is None or mali_crop_month_opening_key is None:
                        raise DatetimeParseError(
                            "Mali/crop_production: strict Make requires the reviewed four-Wave route.")
                    with _strict_date_consumer(self.name, method_name, waves, self.wave_folder_map):
                        return fresh_make_country()
                elif ethiopia_month_make:
                    ethiopia_crop_month_opening_key = self._table_cache_hash(method_name, self.waves)
                    ethiopia_crop_month_make_inputs = (
                        _ethiopia_crop_month_make_ownership(self) if prefer_make_backend else None)
                    if ethiopia_crop_month_make_inputs is None or ethiopia_crop_month_opening_key is None:
                        raise DatetimeParseError(
                            "Ethiopia/crop_production: strict Make requires the reviewed five-Wave route.")
                    with _strict_date_consumer(self.name, method_name, waves, self.wave_folder_map):
                        return fresh_make_country()
                # GH #1039: a `materialize: make` table whose country level
                # has no rule and no script is built from its waves, exactly
                # as the default backend builds it -- not handed to a country
                # make target that cannot exist (and that, on a warm root,
                # answered with whatever `var/<t>.parquet` was lying there).
                # With `prefer_make_backend` this branch is reached only when
                # the predicate found no builder, so `load_from_waves` is told
                # not to fall back to one either.
                elif has_data_scheme_entry and not (
                        prefer_make_backend
                        and self._has_country_builder(method_name)):
                    df = load_from_waves(waves, country_builder=not prefer_make_backend)
                else:
                    if has_data_scheme_entry and prefer_make_backend:
                        if self.name == 'Nigeria' and method_name == 'interview_date':
                            # The managed graph admits the reviewed physical
                            # script owners only. Other configurations retain
                            # their existing explicit Make policy.
                            declared = self._make_wave_inputs(method_name)
                            known = _interview_date_script_folders(self.name)
                            if (any(self.wave_folder_map.get(w, w) in known for w in waves)
                                    and set(declared) == {
                                        Path(self.name) / folder / '_' / 'interview_date.parquet'
                                        for folder in known}
                                    and all(not yaml_path for _, yaml_path in declared.values())):
                                nigeria_date_make_inputs = declared
                                with _strict_date_consumer(self.name, method_name,
                                                           waves, self.wave_folder_map):
                                    return fresh_make_country()
                        if (self.name == 'Tanzania' and method_name == 'crop_production'
                                and _date_strict() and _tanzania_private_crop_make(self.file_path)):
                            declared = self._make_wave_inputs(method_name)
                            known = {'2019-20', '2020-21'}
                            if (any(str(w) in known for w in waves)
                                    and set(declared) == {
                                        Path(self.name) / folder / '_' / 'crop_production.parquet'
                                        for folder in known}
                                    and all(not yaml_path and tuple(logical) == (path.parts[1],)
                                            for path, (logical, yaml_path) in declared.items())):
                                tanzania_crop_make_inputs = declared
                                with _strict_date_consumer(self.name, method_name,
                                                           waves, self.wave_folder_map):
                                    return fresh_make_country()
                        if (self.name, method_name) == ('Niger', 'crop_production') and _date_strict():
                            if (not any(os.getenv(key) for key in
                                        ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS'))
                                    and _tanzania_private_make_flag(
                                        self.file_path, 'LSMS_NIGER_CROP_MONTH_PRIVATE_MAKE')):
                                declared = self._make_wave_inputs(method_name)
                                known = {'2011-12', '2014-15', '2018-19', '2021-22'}
                                if declared == {
                                        Path('Niger') / folder / '_' / 'crop_production.parquet':
                                        ([folder], False) for folder in known}:
                                    niger_crop_month_make_inputs = declared
                                    with _strict_date_consumer(self.name, method_name,
                                                               waves, self.wave_folder_map):
                                        return fresh_make_country()
                            if '2014-15' in map(str, waves):
                                # Unsupported Make configurations may still
                                # reuse verified warm evidence, not mint it.
                                with _strict_date_consumer(self.name, method_name,
                                                           waves, self.wave_folder_map):
                                    return fresh_make_country(require_existing_niger_month=True)
                        return fresh_make_country()
                    df = run_make_target(
                        method_name,
                        strict_country_make=(has_data_scheme_entry
                                             and prefer_make_backend))
                    if df is None:
                        raise _rebuild_failure_error(self.name, method_name)
                    # Country builders can return every wave regardless of the
                    # request. Reuse the cache route's selection contract,
                    # including full-country and no-t pass-through semantics.
                    df = self._restrict_to_waves(df, waves)
            except Exception as error:
                # broad catch intentional: tee-into-log then re-raise so
                # _log_issue() captures every materialization failure for
                # the issues tracker before the exception propagates.
                _log_issue(self.name, method_name, waves, error)
                raise
        final = finish_frame(df)
        if _food_empty_evidence is not None:
            _food_empty_evidence.frame = (
                final if (_food_empty_evidence.frame is df
                          and _typed_food_acquired_empty(final, scheme_entry)) else None)
        return final

    def _panel_json_source(self, name: str) -> Path:
        """Select a JSON with the same private precedence as load_json_cache."""
        from .paths import data_root

        path = data_root(self.name) / "_" / f"{name}.json"
        return path if path.exists() else self.file_path / "_" / path.name

    def _panel_json_hash_parts(self) -> list[str]:
        """Record the selected maps. The build-input scans hash bundled files."""
        parts = []
        for name in sorted(JSON_CACHE_METHODS):
            chosen = self._panel_json_source(name)
            key = "bundled" if chosen.parent == self.file_path / "_" else cached_file_hash(chosen)
            parts.append(f"{name}=" + (key or "unreadable"))
        return parts

    def _panel_source_keys(self) -> tuple[str | None, str | None]:
        return tuple(cached_file_hash(self._panel_json_source(name))
                     for name in ("panel_ids", "updated_ids"))

    def _refresh_panel_sources(self) -> None:
        """Check both maps once per table request, before a build can use them.

        A roster or derived table may be requested before sample(). A
        previously used Country must not write the old walk under a new
        table hash. Keep the crosswalk stable within the individual walk.
        """
        # Only _compute_panel_ids establishes a source snapshot. Test
        # doubles that supply a private walk for derivation_inputs (#1562)
        # have no snapshot or separate cache identity. A real (None, None)
        # snapshot must still notice JSON files that appear later.
        if ("_panel_sources" not in self.__dict__ or not self._panel_ids_attempted
                or self.assume_cache_fresh or "panel_ids" not in self.data_scheme):
            return
        if self._panel_sources != self._panel_source_keys():
            self._compute_panel_ids()

    def _load_optional_panel_ids(self) -> None:
        """Use the same optional map policy on ordinary and trusted rows."""
        try:
            self._refresh_panel_sources()
            _ = self.updated_ids
        except (json.JSONDecodeError, UnicodeDecodeError):
            # A present but corrupt crosswalk is never optional absence.
            raise
        except (FileNotFoundError, KeyError, ValueError):
            pass  # updated_ids not available for this country

    def _compute_panel_ids(self) -> None:
        """
        Compute and cache both panel_ids and updated_ids.

        Records completed attempts via ``self._panel_ids_attempted`` so the
        property accessors don't re-run a legitimate miss on every access.
        Unexpected failures remain retryable, including corrupt JSON.
        Countries that don't declare ``panel_ids`` in their
        data_scheme are silently absent (no warning); countries that
        declare it but fail to materialize trigger the loud warning, which
        is the case worth surfacing.
        """
        # Also guards recursive table loads while this computation is active.
        self._panel_ids_attempted = True

        # Declared-absent: no panel_ids in data_scheme means the country
        # is intentionally cross-section / non-panel.  Don't even try to
        # aggregate — that would emit a "Data scheme does not contain
        # panel_ids" warning from _aggregate_wave_data.
        if 'panel_ids' not in self.data_scheme:
            self._panel_ids_cache = None
            self._updated_ids_cache = None
            return

        # A property read can load a repaired map between requests.
        # Track what was loaded, not the last table call's inputs.
        self._panel_ids_cache = self._updated_ids_cache = None
        try:
            self._panel_sources = (None if self.assume_cache_fresh
                                   else self._panel_source_keys())
            panel_ids_dic = self._aggregate_wave_data(None, 'panel_ids')
            if isinstance(panel_ids_dic, dict):
                updated_ids_dic = self._aggregate_wave_data(None, 'updated_ids')
                self._panel_ids_cache = panel_ids_dic
                self._updated_ids_cache = updated_ids_dic
            elif isinstance(panel_ids_dic, pd.DataFrame) and not panel_ids_dic.empty:
                panel_ids_dic, updated_ids_dic = panel_ids(panel_ids_dic)
                self._panel_ids_cache = panel_ids_dic
                self._updated_ids_cache = updated_ids_dic
            else:
                # Declared but materialization failed — this IS noteworthy.
                logger.warning(
                    f"Panel IDs declared in data_scheme but not materialized "
                    f"for {self.name}."
                )
                self._panel_ids_cache = None
                self._updated_ids_cache = None
        except Exception as error:
            # Preserve the historical optional-absence classes consumed by
            # _aggregate_wave_data, except malformed/undecodable JSON (both
            # ValueErrors): present corrupt input is never absence (#1590).
            if (isinstance(error, (json.JSONDecodeError, UnicodeDecodeError))
                    or not isinstance(error, (FileNotFoundError, KeyError, ValueError))):
                self._panel_ids_attempted = False
                self._panel_ids_cache = None
                self._updated_ids_cache = None
            raise

    @property
    def panel_ids(self) -> dict[str, Any] | None:
        """Raw panel-ID tables keyed by wave.  Computed lazily on first access.

        Gated on ``_panel_ids_attempted`` rather than the cache value so a
        legitimate negative result (country without panel design) is
        cached as ``None`` without re-running ``_compute_panel_ids``.
        """
        if not self._panel_ids_attempted:
            self._compute_panel_ids()
        return self._panel_ids_cache

    @property
    def updated_ids(self) -> dict[str, dict[str, str]] | None:
        """Mapping ``{old_id: new_id}`` per wave for ID harmonization.  Computed lazily."""
        if not self._panel_ids_attempted:
            self._compute_panel_ids()
        return self._updated_ids_cache

    def cached_datasets(self) -> list[str]:
        """
        List dataset names currently cached for this country.

        Discovers caches at three locations under ``data_root()``
        (DVC blob cache L1 lives under ``dvc-cache/`` and is not enumerated
        by this method):

        - **L2-country**: ``data_root(country)/var/*.parquet``.
        - **Country-level companion**: ``data_root(country)/_/*.{parquet,json}``.
        - **L2-wave**: ``data_root(country)/{wave}/_/*.parquet`` for
          every wave subdirectory (excluding the special ``_/`` and
          ``var/`` directories above).  This catches script-path tables
          (Nigeria's PP/PH ``household_roster``, Tanzania's multi-round
          tables) whose only cache lives at the wave level.
        """
        cache_files: list[Path] = []
        country_root = data_root(self.name)
        var_dir = country_root / "var"
        underscore_dir = country_root / "_"

        if var_dir.exists():
            cache_files.extend(var_dir.glob("*.parquet"))
        if underscore_dir.exists():
            cache_files.extend(underscore_dir.glob("*.json"))
            cache_files.extend(underscore_dir.glob("*.parquet"))

        # L2-wave: any direct subdir of the country root with a
        # ``_/`` containing parquets, excluding the two special dirs
        # already handled above.
        if country_root.exists():
            for wave_dir in country_root.iterdir():
                if not wave_dir.is_dir() or wave_dir.name in ("_", "var"):
                    continue
                wave_underscore = wave_dir / "_"
                if wave_underscore.exists():
                    cache_files.extend(wave_underscore.glob("*.parquet"))

        datasets = []
        for path in cache_files:
            if path.suffix == ".json" and path.stem not in JSON_CACHE_METHODS:
                continue
            datasets.append(path.stem)
        return sorted(set(datasets))

    def clear_cache(
        self,
        methods: list[str] | None = None,
        waves: list[str] | None = None,
        dry_run: bool = False,
    ) -> list[Path]:
        """
        Remove cached files for this country.

        Clears two parquet tiers (the L1 DVC blob cache is left alone;
        evict it manually with ``rm -rf {data_root}/dvc-cache`` if you
        really mean to re-fetch from S3) plus DVC build artifacts:

        - **L2-country** at ``data_root(country)/var/{method}.parquet``
          and the JSON-companion ``data_root(country)/_/{method}.parquet|json``.
        - **L2-wave** at ``data_root(country)/{wave}/_/{method}.parquet``
          for every wave the country knows about (via :attr:`waves`).
          Both YAML-path tables (cached on first ``Wave.grab_data`` call,
          since the 2026-04-15 L2-wave addition) and script-path
          tables (written by ``_/{method}.py`` via
          :func:`local_tools.to_parquet`) live here.
        - **DVC build artifacts** under ``lsms_library/countries/{country}/...``
          when ``waves=`` is passed (resolved via the materialize stage map).

        If ``methods`` is None, all cached datasets are removed.
        Returns list of deleted file paths.
        """
        removed: list[Path] = []
        targets = list(dict.fromkeys(methods or self.cached_datasets()))

        # Discover L2-wave caches by globbing the country root.
        # We *cannot* derive directory names from ``self.waves`` because
        # countries with per-round ``t`` values write under the round
        # name, not the wave-folder name (e.g. Nigeria's
        # ``2012-13/_/household_roster.py`` writes to
        # ``data_root/Nigeria/{2012Q3,2013Q1}/_/household_roster.parquet``).
        # The country root may not exist if nothing has been cached yet.
        country_root = data_root(self.name)
        l2_caches_by_method: dict[str, list[Path]] = {}
        if country_root.exists():
            for method in targets:
                # Match any *direct* subdir of the country root that has
                # an _/{method}.parquet — excludes ``_/`` (companion) and
                # ``var/`` (L2-country) which are already handled below.
                hits = [
                    p for p in country_root.glob(f"*/_/{method}.parquet")
                    if p.parent.parent.name not in ("_", "var")
                ]
                if hits:
                    l2_caches_by_method[method] = hits

        for method in targets:
            json_cache = country_root / "_" / f"{method}.json"
            parquet_cache = country_root / "_" / f"{method}.parquet"
            var_cache = country_root / "var" / f"{method}.parquet"
            l2_caches = l2_caches_by_method.get(method, [])

            for candidate in (json_cache, parquet_cache, var_cache, *l2_caches):
                if candidate.suffix == ".json" and candidate.stem not in JSON_CACHE_METHODS:
                    continue
                if candidate.exists():
                    removed.append(candidate)
                    if not dry_run:
                        candidate.unlink()

        build_removed: list[Path] = []
        if waves:
            try:
                stage_map = _load_materialize_stage_map(str(self.file_path.parent))
            except FileNotFoundError:
                stage_map = {}
            for method in targets:
                for wave in waves:
                    info = stage_map.get((self.name, wave, method))
                    if info:
                        build_path = (self.file_path.parent / info.output_path).resolve()
                        if build_path.exists():
                            build_removed.append(build_path)
                            if not dry_run:
                                build_path.unlink()

        removed.extend(build_removed)
        return removed
    
    def panel_attrition(
        self, waves=None, index='i', return_ids=False, split_households_new_sample=True,
        *, feature: str | pd.DataFrame = 'household_roster',
    ):
        """Count distinct IDs and their overlap across survey rounds.

        By default use the household roster in the order of ``self.waves``.
        Pass ``feature=`` a table name in ``self.data_scheme`` or a DataFrame
        for this country. A supplied frame can already be filtered. Its ``t``
        and ``index`` keys can be columns or named index levels.

        An explicit ``waves`` selection keeps the first occurrence of each
        requested survey round. A round absent from the table contributes
        zero IDs. Counts are missing below the diagonal. With ``return_ids``
        also return sets of matching IDs keyed by the two round labels.
        A selection containing only absent rounds may require reading the
        full table to get a keyed result.

        Set ``split_households_new_sample=False`` only for surveys that encode
        split lineage with underscore suffixes. It counts each matching ID
        in the column round once. A split with a fresh, unrelated ID needs
        a separate crosswalk.
        """
        from .local_tools import panel_attrition

        if waves is None:
            selected = self.waves
        else:
            requested = [waves] if isinstance(waves, str) else waves
            selected = list(dict.fromkeys(self._validate_waves(requested)))

        if isinstance(feature, str):
            # panel_ids is the survey's ID mapping, not a table reader.
            if feature not in self.data_scheme or feature == 'panel_ids':
                raise ValueError(f"{feature!r} is not a registered table for {self.name}")
            if not selected:
                frame = pd.DataFrame(columns=['t', index])
            else:
                reader = getattr(self, feature)
                subset = len(selected) < len(self.waves)
                # Some country compilers need at least one producing wave
                # (#1831). With no such input, count from the full table
                # instead of invoking the compiler on an empty selection.
                if (subset and feature in self.resources.get('Independent Wave Leaves', {})
                        and not any(feature in self[w].data_scheme for w in selected)):
                    frame = reader(waves=self.waves)
                else:
                    frame = reader(waves=selected)
                    # An absent derived slice (Mali food_expenditures) can
                    # lack even the round key. Verify against the full
                    # reader. Never interpret a read error as zero IDs.
                    if (subset and len(frame) == 0
                            and 't' not in frame.index.names and 't' not in frame):
                        frame = reader(waves=self.waves)
        elif isinstance(feature, pd.DataFrame):
            from ._pooled import country_codes, has_country

            frame = feature
            if has_country(frame):
                if (frame.index.names.count('country')
                        + frame.columns.tolist().count('country') != 1):
                    raise ValueError("Ambiguous 'country' key. Supply exactly one copy.")
                _, labels = country_codes(frame, 'panel_attrition')
                if labels and labels != [self.name]:
                    raise ValueError(
                        f"panel_attrition expected {self.name} alone, "
                        f"found countries {labels}"
                    )
        else:
            raise TypeError("feature must be a registered table name or a DataFrame")

        return panel_attrition(
            frame, waves=selected, index=index, return_ids=return_ids,
            split_households_new_sample=split_households_new_sample,
        )

    # Tables that can be derived from food_acquired via transformations
    _FOOD_DERIVED = {
        'food_expenditures': 'food_expenditures_from_acquired',
        'food_prices': 'food_prices_from_acquired',
        'food_quantities': 'food_quantities_from_acquired',
    }

    # Tables that can be derived from household_roster via transformations
    _ROSTER_DERIVED = {
        'household_characteristics': 'roster_to_characteristics',
    }

    # Deprecated table names: name -> deprecation message
    _DEPRECATED = {
        'locality': (
            "Country('Uganda').locality() is deprecated and will be removed "
            "in a future release. The data it carries is now first-class in "
            "two separate tables:\n\n"
            "  * (i, t) -> v  (household -> cluster)     via  Country(X).sample()\n"
            "  * (t, v) -> Region, Rural, District, ... via  Country(X).cluster_features()\n\n"
            "For callers who need the legacy (i, t, m) -> v shape, a "
            "compatibility shim is available:\n\n"
            "    from lsms_library.transformations import legacy_locality\n"
            "    loc = legacy_locality(Country('Uganda'))\n\n"
            "See docs/migration/locality.md for details."
        ),
        'area_output': (
            "Country('EthiopiaRHS').area_output() is deprecated and will be "
            "removed in a future release. The HH-level (t, i) wide crop table "
            "is subsumed by the item-level crop_production (t, i, j) feature "
            "(GH #438), which covers more waves (R1-R4 + R6 + R7):\n\n"
            "    Country('EthiopiaRHS').crop_production()  # (t, i, v, j, u)\n\n"
            "For callers who need the legacy wide (t, i) shape, a compatibility "
            "shim is available:\n\n"
            "    from lsms_library.transformations import legacy_area_output\n"
            "    ao = legacy_area_output(Country('EthiopiaRHS'))"
        ),
    }

    def __getattr__(self, name):
        '''
        This method is triggered when an attribute is not found in the instance, but exists in the `data_scheme`.
        It dynamically generates a method to aggregate data for the requested attribute.

        For example, if a user calls `country_instance.food_acquired()` and `food_acquired` is part of the `data_scheme` but not an existing method,
        the method will dynamically create a function to handle data aggregation for `food_acquired`.

        For derived food tables (food_expenditures, food_prices, food_quantities),
        if no parquet/script exists but food_acquired is available, the table is
        derived automatically via transformations.  Similarly, household_characteristics
        can be derived from household_roster via roster_to_characteristics.

        Deprecated tables (listed in _DEPRECATED) emit a DeprecationWarning and
        return the compatibility shim output rather than raising AttributeError.
        The deprecation check fires before the data_scheme check so it takes
        effect even if the entry was accidentally left in data_scheme.yml.
        '''
        # Deprecated tables: warn and delegate to shim before anything else
        if name in self._DEPRECATED:
            dep_msg = self._DEPRECATED[name]

            def method(*args, **kwargs):
                warnings.warn(dep_msg, DeprecationWarning, stacklevel=2)
                from .transformations import legacy_locality, legacy_area_output
                _shims = {'locality': legacy_locality,
                          'area_output': legacy_area_output}
                return _shims[name](self)

            method.__name__ = name
            method.__qualname__ = f"Country.{name}"
            method.__module__ = self.__class__.__module__
            method.__doc__ = (
                f"[DEPRECATED] {dep_msg}\n\n"
                "This method will be removed in a future release."
            )
            try:
                object.__setattr__(self, name, method)
            except (AttributeError, TypeError):
                pass
            return method

        # GH #2395: calculated from plot_inputs, so never declared; a country
        # serves it when it has the rules file the calculation reads.
        crop_expenditures = name == 'crop_expenditures' and _crop_expenditures.supports(self.name)
        if (name in self.data_scheme or name in self._FOOD_DERIVED or name in self._ROSTER_DERIVED
                or crop_expenditures):
            def method(waves=None, market=None, labels='Preferred', age_cuts=None,
                       units=None, volume_as_mass=True, currency=None, numeraire=None,
                       basis=None, valuation=None, period=None, *,
                       metrology=None, allow_inferred=True, shipped_factors=None,
                       holdout=None, harmonised=False, view=None):
                # Table-gated kwargs and invalid values are refused before
                # anything is read, by the one rule Feature also applies up
                # front (_check_table_kwargs, GH #1911).  Use the values it
                # returns: a one-shot valuation= / age_cuts= iterator comes
                # back as a tuple, where the one passed in is spent.
                checked = _check_table_kwargs(
                    name, labels=labels, age_cuts=age_cuts, units=units,
                    basis=basis, valuation=valuation, period=period,
                    volume_as_mass=volume_as_mass, metrology=metrology,
                    allow_inferred=allow_inferred, shipped_factors=shipped_factors,
                    holdout=holdout, harmonised=harmonised, view=view)
                age_cuts, valuation = checked['age_cuts'], checked['valuation']
                if checked['holdout'] is not None:
                    # GH #2289: a mapping naming a country this call does not
                    # read is refused here, before anything is read.
                    checked['holdout'].require_read((self.name,))
                # `labels` has two faces; see _split_labels_arg.  `j_labels`
                # is the historical scalar (food's fine->coarse rename of the
                # `j` level); `map_labels` is the {target: variant} selection
                # applied at the categorical-mapping site.
                j_labels, map_labels = _split_labels_arg(labels)
                if period is not None:
                    # GH #851 Phase II: the one-shot handoff is per country,
                    # so it is claimed here, after the refusal.
                    from .recall import (_claim_period_handoff,
                                         _offer_period_continuation)
                    from .errors import PeriodUnavailableError
                    period_ticket = _claim_period_handoff(self, name, period)
                if currency is not None:
                    if currency not in {'index', 'column'}:
                        raise ValueError(
                            f"{name}() currency= must be 'index', 'column', or None; "
                            f"got {currency!r}"
                        )
                    if not is_monetary_table(name, self.name):
                        raise TypeError(
                            f"{name}() got an unexpected keyword argument 'currency'; "
                            "only tables with monetary columns accept it."
                        )
                if numeraire is not None:
                    if currency is not None:
                        raise ValueError(
                            f"{name}(): pass either currency= or numeraire=, not both."
                        )
                    if not is_monetary_table(name, self.name):
                        raise TypeError(
                            f"{name}() got an unexpected keyword argument 'numeraire'; "
                            "only tables with monetary columns accept it."
                        )
                    from .conversion import conversion_targets
                    if numeraire not in conversion_targets():
                        raise ValueError(
                            f"{name}(): unknown numeraire {numeraire!r}; "
                            f"available: {conversion_targets()}"
                        )
                    # Attach the LCU label as an index level so the post-step
                    # convert() can relabel it to the target basis.
                    currency = 'index'
                if crop_expenditures:
                    return _crop_expenditures.serve(
                        self, waves=None if waves is None else self._validate_waves(waves),
                        view=checked['view'], units=units, metrology=metrology,
                        holdout=checked['holdout'], market=market,
                        currency=currency, numeraire=numeraire)
                if units == 'iu':
                    from .metrology import Metrology
                    if isinstance(metrology, Metrology):
                        # The fit owns its wave labels, reports and target mapping.
                        # Never join a snapshot to today's cache by household.
                        if market is not None or numeraire is not None:
                            raise TypeError("A fitted result fixes its market and currency basis")
                        return metrology.bind(name).read_country(
                            self.name, waves=waves, currency=currency,
                            units=units, allow_inferred=allow_inferred,
                        )
                    from .metrology._food import live_ladder
                    ladder = live_ladder(metrology)
                # Validate live requests before valuation's geographic lookup
                # or any derived fallback can touch data (ledger 1210, §§2/4).
                if waves is not None:
                    waves = self._validate_waves(waves)
                if units == 'iu' and 'food_acquired' not in self.data_scheme:
                    raise UnitsUnavailableError(units=units, missing=['food_acquired'],
                                                country=self.name, table=name)
                # Set when a derivation failed and the legacy path is being tried.
                derive_failure = None
                # For derived food tables, try deriving from food_acquired first
                # before falling back to wave-level scripts / make
                if (name in self._FOOD_DERIVED
                        and 'food_acquired' in self.data_scheme):
                    from .transformations import (food_expenditures_from_acquired,
                                                  food_prices_from_acquired,
                                                  food_quantities_from_acquired)
                    transform_fn = {
                        'food_expenditures': food_expenditures_from_acquired,
                        'food_prices': food_prices_from_acquired,
                        'food_quantities': food_quantities_from_acquired,
                    }[name]
                    transform_kwargs = {}
                    if name in {'food_prices', 'food_quantities'}:
                        if units == 'iu':
                            # A separate read-time view keeps this option out of
                            # the build dependencies of nutrition scripts (#1509).
                            transform_fn = ladder.apply
                            transform_kwargs['country'] = self
                            transform_kwargs['allow_inferred'] = allow_inferred
                        else:
                            if units is not None:
                                transform_kwargs['units'] = units
                            transform_kwargs['volume_as_mass'] = volume_as_mass
                        # GH #919: the country's own declared unit masses, keyed
                        # on both the raw label and the Preferred Label so the
                        # transform needs no knowledge of label harmonisation or
                        # of dispatch order.
                        transform_kwargs['unit_kg'] = self._unit_kg_factors()
                        # GH #1042: declared (item, unit) cells that get no
                        # inferred kg (``_/no_kg_factor.yml``).
                        transform_kwargs['no_kg'] = self._no_kg_factor_cells()
                    if name == 'food_expenditures' and basis is not None:
                        transform_kwargs['basis'] = basis
                    coverage = {}
                    coverage_slot = None
                    # GH #2147: acquisition rows the purchase-gap rung filled,
                    # or None when the call did not run it.
                    gap_record = {'filled': None, 'prior': None}
                    if name == 'food_expenditures':
                        from ._food_expenditure_coverage import (
                            ATTRS_KEY, PURCHASE_ATTRS_KEY,
                            _attach_coverage, _claim_coverage_handoff,
                            _file_purchase_gap_fills, _observe_expenditure,
                            _result_coverage, _reviewed_sources,
                        )
                        sources = _reviewed_sources(self, waves) if basis == 'total' else {}
                        coverage_slot = _claim_coverage_handoff(self)

                        def _observe_valuation(original, valued):
                            coverage.update(_observe_expenditure(original, valued, sources))
                            if valued is not None and 'valuation_purchase_gaps' in valued.attrs:
                                gap_record['filled'] = _file_purchase_gap_fills(
                                    self.name, original, valued)

                        transform_kwargs['_observe_valuation'] = _observe_valuation
                    if name == 'food_expenditures' and valuation is not None:
                        transform_kwargs['valuation'] = valuation
                        transform_kwargs['geo'] = self._valuation_geo(waves, rungs=valuation)
                    # GH #1487: kilograms estimated from a wave subset depend
                    # on the subset.  A kg-using subset request reads every wave
                    # and the transform serves the subset, so it is a slice of
                    # the all-waves result.  A request naming every wave is that
                    # result, and takes the line it always took.
                    subset_kg = (waves is not None
                                 and units in _KG_FACTOR_MODES.get(name, ())
                                 and {str(w) for w in waves} < {str(w) for w in self.waves})
                    if subset_kg:
                        transform_kwargs['serve_waves'] = waves
                    # GH #1512: no requested wave declares the table and no
                    # country builder can make it, so the answer is 0 rows
                    # whatever the other waves hold.  The all-waves read is
                    # then only cost: about 8 s warm and 75 s cold on Mali.
                    no_source = (subset_kg
                                 and self._proven_absent('food_acquired', waves))
                    derived = None
                    proved_empty = False
                    try:
                        if subset_kg and not no_source:
                            with _read_audit_waves('food_acquired', waves):
                                fa = self._aggregate_wave_data(None, 'food_acquired')
                        elif (name == 'food_expenditures' and waves
                              and set(waves) < set(self.waves)
                              and not getattr(self, 'assume_cache_fresh', False)
                              and os.getenv('LSMS_BUILD_BACKEND', 'dvc').lower() == 'dvc'):
                            evidence = _FoodAcquiredEmptyEvidence(frozenset(waves))
                            fa = self._aggregate_wave_data(waves, 'food_acquired',
                                                           _food_empty_evidence=evidence)
                            proved_empty = evidence.frame is fa and fa is not None
                        else:
                            fa = self._aggregate_wave_data(waves, 'food_acquired')
                        if isinstance(fa, pd.DataFrame) and (no_source or proved_empty or not fa.empty
                                                            or units == 'iu'):
                            derived = transform_fn(fa, **transform_kwargs)
                            if units == 'iu':
                                from .metrology._food import period_visits, quantities
                                if period is not None:
                                    # Use commensurable visit amounts for the
                                    # recall shortfall, never raw unit counts.
                                    fa = period_visits(derived)
                                derived = quantities(derived)
                            scheme_entry = self._materialization_entry(name)
                            if name == 'food_expenditures':
                                # GH #2147: the derivations summary this frame
                                # carries from food_acquired, which the
                                # finalize attach replaces (see the settle).
                                from ._food_expenditure_coverage import (
                                    _derivation_summary)
                                gap_record['prior'] = _derivation_summary(derived, self.name)
                            derived = self._finalize_result(
                                derived, scheme_entry, name, currency=currency,
                                labels=map_labels,
                                units=((units or 'kgvalue') if name == 'food_prices'
                                       else None))
                    except UnitsUnavailableError as exc:
                        # GH #828: the requested units= basis needs a column
                        # this country's food_acquired does not carry.  Never
                        # fall through to the legacy path (it cannot honour
                        # units=); name the country so Feature can degrade.
                        # Same strictness as the generic handler below: an
                        # explicit units= / labels= dict / valuation= cannot
                        # be honoured by the legacy path, so it re-raises.
                        # Only a bare call (all three defaulted) keeps the
                        # pre-#828 legacy fall-through, and not on a kilogram
                        # subset (GH #1487, see below) or where there is
                        # nothing to fall through to (GH #1516).
                        if (units is not None or map_labels or valuation is not None
                                or period is not None or subset_kg or not self._legacy_can_build(name, waves)):
                            raise exc.for_country(self.name) from exc
                        self._warn_legacy_fallback(name, 'food_acquired', exc)
                        derive_failure = exc.for_country(self.name)
                        derived = None
                    except (FileNotFoundError, KeyError, ValueError, RuntimeError) as exc:
                        if subset_kg:
                            # GH #1512: the failure can name a wave the caller
                            # did not ask for, which reads like a bug.
                            exc.add_note(
                                f"{name}(waves={list(waves)}) reads every wave of "
                                "food_acquired, because kilogram factors are "
                                "estimated from all of them (GH #1487), so this "
                                "may be a wave you did not request. A mode that "
                                "reads no factor stays on the request: "
                                "units='units' or units='unitvalue'.")
                        if (units is not None or map_labels or valuation is not None
                                or period is not None or subset_kg or type(exc) not in _GENERIC_BUILD_FAILURES
                                or not self._legacy_can_build(name, waves)):
                            # GH #1532: a named class is a statement, never a
                            # failed build; see _GENERIC_BUILD_FAILURES.
                            #
                            # GH #1487: a kilogram subset also raises when it was
                            # a default call, whichever wave failed.  Its waves
                            # declare no `food_quantities`, so the legacy path
                            # reads the failure as proven absence and serves 0
                            # rows with no error (Mali, 2018-19 with 2014-15
                            # broken: 162,032 rows on base).  GH #1512 / #1516:
                            # the same wherever the legacy path cannot build the
                            # table, whose subset answer is 0 rows and whose
                            # all-waves answer ("Could not materialize") hides
                            # this exception.
                            #
                            # Caller explicitly asked for canonical units= /
                            # labels= / valuation= behaviour; the legacy
                            # fall-through path can't honour any of them, so
                            # surface the failure rather than silently returning
                            # un-units-aware, un-relabelled or UNVALUED data.
                            # (Without this, a bad labels= dict raised by
                            # _apply_categorical_mappings would be swallowed
                            # here and degrade to the legacy path -- and a
                            # valuation= that could not run would come back
                            # looking exactly like one that ran and changed
                            # nothing, which is the worse failure of the two.)
                            raise
                        self._warn_legacy_fallback(name, 'food_acquired', exc)
                        derive_failure = exc
                        derived = None
                    if derived is not None:
                        if name == 'food_expenditures':
                            derived = _recover_food_expenditure_clusters(derived, fa)
                            # The acquisition frame may carry attrs through
                            # aggregation. Only disclose this call's coverage.
                            derived.attrs.pop(ATTRS_KEY, None)
                            derived.attrs.pop(PURCHASE_ATTRS_KEY, None)
                        # Relabel is outside the except so user-facing KeyErrors
                        # (bad labels=) propagate instead of silently falling
                        # through to the legacy aggregation path.
                        _assert_label_targets_present(derived, map_labels,
                                                      country=self.name, table=name)
                        def _finish_food_result(value):
                            # BELT-AND-BRACES, and the reason matters because a
                            # wrong one is exactly the failure CLAUDE.md corrects
                            # for _join_v_from_sample.  Measured 2026-09-09: the
                            # post-steps below already re-attach `attrs`
                            # themselves (_add_market_index at country.py:2547,
                            # _relabel_j at :2899, and `convert` likewise), and on
                            # THIS path `v` is already an index level so
                            # _join_v_from_sample skips rather than merging -- so
                            # nothing in the current pipeline would drop the
                            # tallies without this line.  It is kept anyway: the
                            # governing rule is that `attrs` survive only when
                            # every input AGREES (CLAUDE.md, "Panel ID Transitive
                            # Chains"), so a future post-step that grows a second,
                            # disagreeing input would drop them SILENTLY.  Do not
                            # read this as "the merges below drop attrs"; they do
                            # not, today.
                            _val_attrs = {k: v for k, v in value.attrs.items()
                                          if k.startswith('valuation')}
                            reagg = name in {'food_expenditures', 'food_quantities'}
                            value = self._relabel_j(value, j_labels, reaggregate=reagg)
                            if market is not None:
                                value = self._add_market_index(value, column=market, table=name)
                            if numeraire is not None:
                                from .conversion import _conversion_table, convert as _convert
                                with _conversion_table(name):
                                    value = _convert(value, to=numeraire, country=self.name)
                            if _val_attrs:
                                value.attrs.update(_val_attrs)
                            if name == 'food_expenditures':
                                # GH #2147, R9: the framework entry is listed
                                # by _finalize_result on every call; state it
                                # only where the rung ran.
                                from ._food_expenditure_coverage import (
                                    _settle_purchase_gap_derivation)
                                value = _settle_purchase_gap_derivation(
                                    value, self.name, gap_record['filled'],
                                    prior=gap_record['prior'])
                            if coverage_slot is not None:
                                # Feature finishes and filters this same call
                                # (including a period continuation). Passing
                                # counts separately keeps concat attrs unchanged.
                                coverage_slot["counts"] = coverage
                            return value
                        if period is not None:
                            # GH #851 Phase II.  Outside the except for the
                            # same reason as the relabel: a PeriodUnavailable-
                            # Error (a ValueError) must reach the caller, never
                            # fall through to the legacy path, which cannot
                            # honour period=.  Linear and per-t, so applying it
                            # BEFORE the relabel re-sum, market= and
                            # numeraire= is exact.
                            # Use every source in served food_acquired for
                            # the shortfall proxy, even for purchased-only
                            # expenditure (GH #1999). Where visits survive,
                            # a value from any source can evidence a visit.
                            from .recall import to_period
                            try:
                                derived = to_period(derived, self.name, period,
                                                    table=name, visits=fa)
                                if name == 'food_expenditures':
                                    # GH #2147: the Filled_* columns are parts
                                    # of Expenditure and take its factor.
                                    from ._food_expenditure_coverage import (
                                        _scale_purchase_gap_fills)
                                    derived = _scale_purchase_gap_fills(derived, self.name)
                            except PeriodUnavailableError as exc:
                                _offer_period_continuation(
                                    period_ticket, exc,
                                    lambda frame=derived, finish=_finish_food_result:
                                        finish(frame))
                                raise
                        result = _finish_food_result(derived)
                        if coverage and coverage_slot is None:
                            covered = _result_coverage(result, coverage)
                            if covered:
                                _attach_coverage(result, {self.name: covered}, stacklevel=4)
                        return result
                    if units == 'iu':
                        raise UnitsUnavailableError(units=units, missing=['food_acquired'],
                                                    country=self.name, table=name)

                # Derive household_characteristics from household_roster
                if (name in self._ROSTER_DERIVED
                        and 'household_roster' in self.data_scheme):
                    from .transformations import roster_to_characteristics
                    from .unknown_age_audit import collect_unknown_ages, report_unknown_ages
                    derived = None
                    ages: dict[str, Any] = {}
                    try:
                        roster = self._aggregate_wave_data(waves, 'household_roster')
                        if isinstance(roster, pd.DataFrame) and not roster.empty:
                            # Determine final_index from available index levels
                            idx = list(roster.index.names)
                            final_index = [n for n in ['t', 'v', 'i', 'm'] if n in idx]
                            if not final_index:
                                final_index = [n for n in idx if n != 'pid']
                            rc_kwargs = {'drop': 'pid', 'final_index': final_index}
                            if age_cuts is not None:
                                rc_kwargs['age_cuts'] = tuple(age_cuts)
                            derived = roster_to_characteristics(
                                roster, on_members=collect_unknown_ages(ages),
                                **rc_kwargs)
                    except (FileNotFoundError, KeyError, ValueError, RuntimeError) as exc:
                        # GH #1532: a named class is never a failed build.
                        # GH #1516: no country has a legacy route for this
                        # table, so falling through answered 0 rows on a
                        # subset and "Could not materialize" on all waves.
                        if (type(exc) not in _GENERIC_BUILD_FAILURES
                                or not self._legacy_can_build(name, waves)):
                            raise
                        self._warn_legacy_fallback(name, 'household_roster', exc)
                        derive_failure = exc
                        derived = None
                    if derived is not None:
                        # This path never calls _finalize_result, so a mapping-site
                        # `labels=` selection has nowhere to land.  Rather than
                        # ignore it silently, assert the targets exist -- which for
                        # a roster-DERIVED table they never do, because the roster
                        # is aggregated away.  Post-hoc selection here would be
                        # structurally broken anyway: the roster it derives from has
                        # already been mapped onto Preferred Label, so the raw codes
                        # are gone (the same argument as for _relabel_j).
                        _assert_label_targets_present(derived, map_labels,
                                                      country=self.name, table=name)
                        # GH #1136: nor does it inherit the roster's attrs.
                        # roster_to_characteristics reshapes the frame and
                        # serves it with attrs == {}, so the records every
                        # finalized table carries were lost here, and so was
                        # attrs['country'], which demands.prepare_demand_inputs
                        # compares with food_expenditures'.  Each per-wave
                        # record is attached by its own module from THIS
                        # frame's `t` (the waves served, not a copy of the
                        # roster's), with the arguments _finalize_result
                        # uses.  The derivations summary is the roster's:
                        # this table has no Derivation column to count, and
                        # the summary names the table it counted
                        # ('in': 'household_roster').
                        from .derivations import merge_attrs as _merge_derivations
                        derived.attrs['country'] = self.name
                        attach_population(derived, self.name)
                        attach_sampling(
                            derived, self.name,
                            known_waves=self.waves if sampling_records(self.name) else None)
                        carried = _merge_derivations([roster])
                        if carried:
                            derived.attrs['derivations'] = carried
                        # GH #1983: so is the missing-code summary (the
                        # source files read are the roster's).
                        if roster.attrs.get(_missing_codes.ATTRS_KEY):
                            derived.attrs[_missing_codes.ATTRS_KEY] = \
                                roster.attrs[_missing_codes.ATTRS_KEY]
                        # _add_market_index lives OUTSIDE the except so a
                        # user-facing KeyError (a market= column this country
                        # lacks) propagates, instead of being misread as a
                        # derivation failure and falling through to the legacy
                        # make/DVC path -- which has no rule for the derived
                        # household_characteristics table and so emits spurious
                        # "Makefile execution failed" + a misleading "could not
                        # materialize" error (GH #518).  Mirrors the food-derived
                        # path above.
                        if market is not None:
                            derived = self._add_market_index(derived, column=market, table=name)
                        # GH #2023: outside the except too, so the strict
                        # lever's refusal is never read as a failed build.
                        # Skip the method and its build lock, sampling and
                        # missing-code wrappers to reach the caller's line.
                        return report_unknown_ages(derived, ages, country=self.name,
                                                   stacklevel=6)

                # The selection is carried to _finalize_result out of band (see
                # _LABEL_SELECTION): _aggregate_wave_data is @build_transform()-
                # tagged, so widening its signature would move every table's
                # lsms_cache_hash for a change that cannot alter a cached byte.
                # GH #1829: a proven-empty script visit is answered before it
                # reaches the builder; everything else is _aggregate_wave_data.
                aggregate_assets = name == 'assets' and j_labels in {'Aggregate', 'Aggregate Label'}
                asset_view = _asset_view(self, aggregate_assets) if name == 'assets' else nullcontext()
                try:
                    with _label_selection(name, map_labels), asset_view:
                        if units == 'iu' and name == 'food_acquired':
                            # Match the derived food table's #1487 evidence scope.
                            pool = (waves is not None and set(waves) < set(self.waves)
                                    and not self._proven_absent(name, waves))
                            with (_read_audit_waves(name, waves) if pool else nullcontext()):
                                reports = self._serve_with_proven_empty_visits(
                                    None if pool else waves, name, currency=currency)
                            result = ladder.apply(
                                reports, country=self, serve_waves=waves if pool else None,
                                unit_kg=self._unit_kg_factors(),
                                no_kg=self._no_kg_factor_cells(),
                                allow_inferred=allow_inferred)
                            if pool:
                                # The ladder used all waves. Recompute metadata
                                # from the served slice, even when the slice has
                                # no derivations or curated recall records.
                                for attr in ('population', 'population_resolution',
                                             'sampling', 'sampling_resolution',
                                             'recall', 'derivations'):
                                    result.attrs.pop(attr, None)
                                attach_population(result, self.name)
                                attach_sampling(result, self.name, known_waves=self.waves)
                                attach_recall(result, self.name, name)
                                attach_derivations(result, self.name, name)
                        else:
                            result = self._serve_with_proven_empty_visits(
                                waves, name, currency=currency)
                except Exception as legacy_failure:
                    # A legacy build that fails too does not get to replace the
                    # reason it was tried with "Could not materialize" (GH #1532).
                    if derive_failure is None:
                        raise
                    derive_failure.add_note(
                        f"The legacy build of {name} was tried and failed as well: "
                        f"{type(legacy_failure).__name__}: {legacy_failure}")
                    raise derive_failure
                if (derive_failure is not None
                        and (not isinstance(result, pd.DataFrame) or result.empty)):
                    # Nor does it get to answer a failed derivation with 0 rows.
                    raise derive_failure
                _assert_label_targets_present(result, map_labels,
                                              country=self.name, table=name)
                def _finish_legacy_result(value):
                    if name == 'farm_participation':
                        # GH #2211: a wave whose filter answers are not released
                        # has no rows; say so instead of a bare empty frame.
                        _farm_participation_not_served(
                            value, self.name, self.file_path, waves)
                    if name == 'consumption' and isinstance(value, pd.DataFrame):
                        # GH #2212 / #2166: Currency, the many-to-many refusal,
                        # and harmonised=True -- before market= replaces v.
                        # (`consumption` has no `j`, so it precedes the relabel.)
                        from .consumption import serve as _serve_consumption
                        value = _serve_consumption(value, self.name, harmonised=harmonised)
                    if isinstance(value, pd.DataFrame):
                        if aggregate_assets:
                            value = self._aggregate_asset_labels(value)
                        elif (j_labels is not None and not value.empty
                              and (crop := _j_alias_level(name, value))):
                            # GH #1964 (ruling 2026-12-21): a table whose `j` is
                            # spelled by a declared alias (`crop` on crop_production
                            # / plot_inputs) is relabelled on that level, under the
                            # same contract; Feature renames it to `j` afterwards.
                            # Disjoint from the `j` branch below: the alias is found
                            # only where `j` is not an index level.  Read path: no
                            # @build_transform references this.
                            relabelled = self._relabel_j(value, j_labels, reaggregate=False,
                                                         level=crop)
                            value = _sum_relabel_collisions(
                                value, relabelled, country=self.name, table=name,
                                level=crop, labels=j_labels)
                        elif not value.empty and 'j' in (value.index.names or []):
                            reagg = name in {'food_expenditures', 'food_quantities'}
                            relabelled = self._relabel_j(value, j_labels, reaggregate=reagg)
                            # GH #1964 (rulings 2026-12-21): serve as one the rows the
                            # relabel put on one key, crop_production / plot_inputs only.
                            value = _sum_relabel_collisions(
                                value, relabelled, country=self.name, table=name,
                                level='j', labels=j_labels)
                            if name == 'community_prices' and self.name == 'Mali':
                                # An all-wave parquet also has the s05-only column
                                # on older rows, where it is entirely missing.
                                # Keep historical subset reads independent of cache
                                # coverage, without changing the stored parquet.
                                if (waves is not None and '2018-19' not in waves
                                        and 'SourceProductCode' in value
                                        and value['SourceProductCode'].isna().all()):
                                    value = value.drop(columns='SourceProductCode')
                                if (j_labels is not None
                                        and j_labels.removesuffix(' Label') != 'Preferred'):
                                    value = _preserve_mali_s05_variety(value)
                    if market is not None and isinstance(value, pd.DataFrame) and not value.empty:
                        value = self._add_market_index(value, column=market, table=name)
                    if numeraire is not None and isinstance(value, pd.DataFrame) and not value.empty:
                        from .conversion import _conversion_table, convert as _convert
                        with _conversion_table(name):
                            value = _convert(value, to=numeraire, country=self.name)
                    return value
                if (period is not None and isinstance(result, pd.DataFrame)
                        and not result.empty):
                    # Only a food-derived table reaches here with period= set
                    # (validated above), and only when the derivation from
                    # food_acquired produced nothing.  The record describes
                    # the country's food module whichever path built the
                    # table, so the same strict conversion applies; an
                    # unscaled legacy frame is never returned under period=.
                    # No food_acquired is in scope here, so the ask shortfall
                    # is not measured (attrs['period'] says 'not-measured').
                    from .recall import to_period
                    try:
                        result = to_period(result, self.name, period, table=name)
                    except PeriodUnavailableError as exc:
                        _offer_period_continuation(
                            period_ticket, exc,
                            lambda frame=result, finish=_finish_legacy_result:
                                finish(frame))
                        raise
                if (name == 'crop_disposition' and valuation is not None
                        and isinstance(result, pd.DataFrame)):
                    # GH #2015 stage 2: before market= replaces v, which the
                    # price ladder reads.  A frame with no rows still gets the
                    # valued columns (value_disposition returns at once).
                    from .crop_valuation import value_disposition
                    result = value_disposition(self, result, valuation=valuation,
                                               waves=waves,
                                               shipped_factors=shipped_factors,
                                               holdout=checked['holdout'])
                return _finish_legacy_result(result)
            doc_parts = [
                f"Return {name} as a DataFrame, aggregated across *waves*.\n\n",
                "Parameters\n----------\n",
                "waves : list of str, optional\n",
                "    Subset of waves to include.  Defaults to all available.\n",
                "market : str, optional\n",
                "    Column from cluster_features (e.g. 'Region') to add as\n",
                "    an ``m`` index level for demand estimation.  On a\n",
                "    household table ``m`` replaces ``v`` (inserted after\n",
                "    ``t``; the label comes from ``sample()`` first).  On a\n",
                "    cluster-grain table (``v`` and no ``i``, e.g.\n",
                "    cluster_features, community_prices) ``v`` is kept and\n",
                "    ``m`` is added beside it, labelled from cluster_features\n",
                "    on ``(t, v)``. If there is no market geography, the\n",
                "    country name serves as the market. The result records\n",
                "    that fallback in ``df.attrs['market_fallback']``.\n",
                ("    Tanzania household tables also accept ``'ResidenceRegion'``\n"
                 "    and ``'ResidenceDistrict'`` (region / district). These use\n"
                 "    the sampled cluster in 2008-09 and ``household_residence()``\n"
                 "    by ``(i, t)`` thereafter. A missing name leaves ``m`` NA.\n"
                 if self.name == 'Tanzania' else ''),
                "labels : str or dict, optional\n",
                "    **Scalar form** -- label column to use for the ``j`` index\n",
                "    on derived food tables (food_expenditures,\n",
                "    food_quantities, food_prices).  Defaults to\n",
                "    ``'Preferred'`` (current behaviour).  Other values (e.g.\n",
                "    ``'Aggregate'``) select a same-named column from the\n",
                "    country's ``food_items`` / ``harmonize_food`` table;\n",
                "    ``food_expenditures`` and ``food_quantities`` are\n",
                "    re-aggregated after renaming.  A scalar targets ``j`` and\n",
                "    ONLY ``j``, even on a table that also has a mapped column.\n",
                "    **Dict form** -- ``{target: variant}``, where *target*\n",
                "    names a column or index level (case-insensitive) and\n",
                "    *variant* selects the ``'<variant> Label'`` column (falling\n",
                "    back to ``'<variant>'``) of the country's same-named\n",
                "    ``categorical_mapping`` table.  E.g.\n",
                "    ``labels={'Rural': 'Settlement'}`` decodes the raw\n",
                "    settlement code to the finer ladder instead of the\n",
                "    canonical ``Urban``/``Rural``.  The key ``'j'`` is routed to\n",
                "    the scalar behaviour, so ``labels={'j': 'Aggregate'}`` and\n",
                "    ``labels='Aggregate'`` are the same request.\n",
                "    A trailing ``' Label'`` is stripped, so ``'Aggregate Label'``\n",
                "    is ``'Aggregate'`` and ``'Preferred Label'`` is the no-op.\n",
                "    Every TEXT column that is well-defined on the served\n",
                "    ``Preferred Label`` values is selectable; a NUMERIC\n",
                "    column (``'Code'``, ``'FTC Code'``) is refused.  A\n",
                "    ``j`` the column does not label passes through unrenamed and\n",
                "    is reported on ``result.attrs['labels_unmatched']`` with a\n",
                "    ``LabelPassThroughWarning`` (fatal under\n",
                "    ``LSMS_LABELS_STRICT=1``).  GH #787.  A ``j`` whose\n",
                "    Preferred Label has more than one distinct target in the\n",
                "    column raises ``LabelAmbiguousError`` unconditionally\n",
                "    (with details on ``err.report``).\n",
                "    Raises ``LabelUnavailableError`` (a ``KeyError`` subclass)\n",
                "    when the country cannot honour the request -- it curates no\n",
                "    such label column, or the result has no such target at all;\n",
                "    ``Feature`` degrades over both.  A plain ``KeyError`` means\n",
                "    the mapping table is MALFORMED (no ``Preferred Label``, or\n",
                "    no key column left), which stays loud.\n",
            ]
            if name == 'assets':
                doc_parts.append(
                    "    For assets, ``labels='Aggregate'`` instead uses the\n"
                    "    ``harmonize_assets`` table. It sums only ``Value`` by\n"
                    "    the aggregate key and retains currency metadata. The\n"
                    "    view omits item-level fields such as Quantity, Age and\n"
                    "    Purchase Price. Use the default view for item detail.\n"
                    "    A zero-row answer keeps its empty index and currency\n"
                    "    without requiring curation. Otherwise, missing\n"
                    "    aggregate labels or an unavailable Value make the\n"
                    "    request unavailable. A missing required Value is a\n"
                    "    structural error.\n")
            if name == 'consumption':
                doc_parts.append(
                    "harmonised : bool, optional\n"
                    "    ``True`` returns one annual household total in local\n"
                    "    currency per household, chosen from the producer's\n"
                    "    series and registered as derivations; see\n"
                    "    :func:`lsms_library.consumption.harmonise` (GH #2212).\n"
                )
            if name == 'food_acquired':
                doc_parts.append(
                    "units : {'iu'}, optional\n"
                    "    Keep the reports and append Quantity_iu, iu (kg or L),\n"
                    "    Quantity_iu_se, iu_source and iu_rung. Unconverted rows\n"
                    "    stay present with missing quantities in international units.\n"
                )
            if name == 'crop_disposition':
                doc_parts.append(
                    "valuation : {'sale_price'}, optional\n"
                    "    Value each reported use with a positive quantity at the\n"
                    "    farm-gate sale prices of the same crop, state and wave:\n"
                    "    the household's own, then the median over households at\n"
                    "    v, District, Region and national (10 sales), per unit and\n"
                    "    per kilogram.  A sale priced more than 10x above or\n"
                    "    below the median of three or more other households\n"
                    "    prices nothing, unless it is within 3x of the median of\n"
                    "    three or more others in its cluster.  Adds KgSource,\n"
                    "    ValuationSource,\n"
                    "    valuation_level, valuation_withheld and\n"
                    "    valuation_caution, and counts in\n"
                    "    attrs['crop_disposition_valuation'].  Off by default\n"
                    "    (GH #2015).  See lsms_library.crop_valuation.\n"
                    "shipped_factors : DataFrame, optional\n"
                    "    With valuation=, kilograms for use rows the instrument\n"
                    "    gives none, from a factor table YOU pass (KgFactor, keyed\n"
                    "    on u and any of t, j / crop, condition, country), as\n"
                    "    transformations.harvest_kg(shipped_factors=) takes it;\n"
                    "    served as KgSource='shipped'.  Never used by default.  A\n"
                    "    factor of 0 or below is no offer; one the plausibility\n"
                    "    screen refuses blocks the price-implied kilograms.\n"
                    "holdout : households, or {country: households}, optional\n"
                    "    With valuation=, households whose sales price nothing,\n"
                    "    their own uses included: household ids as served in the\n"
                    "    index level i.  Their rows, recorded sale amounts\n"
                    "    included, are still served, and their uses are valued\n"
                    "    from other households' sales.  Reaches sales read from\n"
                    "    crop_production too (Ethiopia's section 12).  Counts\n"
                    "    are in the valuation record under 'holdout'.  Feature\n"
                    "    takes the {country: households} form only.  Every country\n"
                    "    named must be one the call reads (GH #2289).\n"
                )
            if crop_expenditures:
                doc_parts.append(
                    "view : {'households', 'purchases'}, optional\n"
                    "    The household table (default), or one row per recorded\n"
                    "    purchase line, never added and never converted.\n"
                    "metrology : Metrology, list of them, or dict, optional\n"
                    "    Take the local prices from a fit in place of the median\n"
                    "    over other households: one fit, or several with the\n"
                    "    narrowest place first.  {'sizes': fit} gives sizes to\n"
                    "    units that state none; {'prices': ..., 'sizes': ...}\n"
                    "    does both.\n"
                    "holdout : households, or {country: households}, optional\n"
                    "    Households whose purchases and crop sales price nothing,\n"
                    "    their own use included.  Their rows are still served.\n"
                    "units : {'iu'}, optional\n"
                    "    Append Quantity_iu, iu (kg or L), Quantity_iu_se,\n"
                    "    iu_source and iu_rung.\n"
                    "See lsms_library.crop_expenditures and\n"
                    "docs/guide/crop-expenditures.md (GH #2395).\n"
                )
            if name in {'food_acquired', 'food_quantities'}:
                doc_parts.append(
                    "metrology : Metrology or Metrology.ladder(), optional\n"
                    "    With units='iu', select a pinned fit or a live food ladder.\n"
                    "    By default use the current ladder over all waves.\n"
                    "allow_inferred : bool, optional\n"
                    "    Set False with units='iu' to exclude economic equivalents\n"
                    "    and any borrowing selected on the live ladder.\n"
                    "    International units always keep litres separate from kg.\n"
                )
            if name in {'food_prices', 'food_quantities'}:
                if name == 'food_prices':
                    doc_parts.append(
                        "units : {'kgvalue', 'kgprice', 'unitvalue', 'unitprice'}, optional\n"
                        "    Price basis.  Default ``'kgvalue'`` (Expenditure /\n"
                        "    Quantity_kg, currency per kg).  Other modes:\n"
                        "    ``'unitvalue'`` (Expenditure / Quantity, per native\n"
                        "    u; rows with u='Value' -- where it is the amount\n"
                        "    over itself, 1.0 -- and with u='Unknown' are\n"
                        "    dropped and counted in\n"
                        "    ``attrs['price_rows_dropped']`` as ``currency`` and\n"
                        "    ``unknown``, GH #1129 / #1068),\n"
                        "    ``'kgprice'`` (reported ``Price / kg_per_unit``, where\n"
                        "    ``kg_per_unit`` is kilograms per native unit),\n"
                        "    ``'unitprice'`` (reported Price as-is).\n"
                        "    ``food_acquired.Price`` is whatever the source\n"
                        "    recorded; in some countries (Uganda, measured:\n"
                        "    94-99.9% of rows per wave) it is the statistics\n"
                        "    office's own Expenditure / Quantity, so\n"
                        "    ``'unitprice'`` and ``'unitvalue'`` are NOT\n"
                        "    independent sources (GH #845).  Raises\n"
                        "    ``UnitsUnavailableError`` (a ``ValueError``\n"
                        "    subclass) naming the country and the missing\n"
                        "    column when ``food_acquired`` cannot serve the\n"
                        "    mode -- no ``Price`` for the ``*price`` modes\n"
                        "    (15 of 20 countries with a ``food_acquired``,\n"
                        "    2026-10-17); ``Feature`` drops such countries\n"
                        "    with one warning and\n"
                        "    ``attrs['units_unavailable']`` (GH #828).  See\n"
                        "    :func:`lsms_library.transformations.food_prices_from_acquired`\n"
                        "    and ``slurm_logs/DESIGN_food_prices_units_kwarg_2026-05-06.org``.\n"
                    )
                else:  # food_quantities
                    doc_parts.append(
                        "units : {'kgs', 'units', 'iu'}, optional\n"
                        "    Quantity basis.  Default ``'kgs'`` (kilograms\n"
                        "    where the unit is convertible; native quantity\n"
                        "    carried with native u-tag where it isn't).\n"
                        "    ``'units'`` returns native Quantity per (t,v,i,j,u,s);\n"
                        "    rows with u='Unknown' are dropped, not summed, and\n"
                        "    counted in ``attrs['quantity_rows_dropped']``\n"
                        "    (GH #1068). 'iu' sums converted quantities only,\n"
                        "    with u='kg' and u='L' kept separate. Check\n"
                        "    attrs['iu_coverage'] for unresolved reports.\n"
                        "    See\n"
                        "    :func:`lsms_library.transformations.food_quantities_from_acquired`\n"
                        "    and ``slurm_logs/DESIGN_food_prices_units_kwarg_2026-05-06.org``.\n"
                    )
                doc_parts.append(
                    "volume_as_mass : bool, optional\n"
                    "    Outside IU mode, when ``True`` (default), treat ``1 litre = 1 kg`` for\n"
                    "    fluid units (litre, ml, cl) -- a specific-gravity-1\n"
                    "    approximation, roughly right for water-based foods\n"
                    "    and moderately wrong for cooking oil and alcohol.\n"
                    "    Pass ``False`` to drop fluid units from the hand-coded\n"
                    "    factor map and from the explicit-metric label parser;\n"
                    "    their kg conversion (if any) then comes purely from\n"
                    "    data-driven price-ratio inference.  See GH #231.\n"
                )
                doc_parts.insert(
                    doc_parts.index("waves : list of str, optional\n") + 2,
                    "    In a kilogram mode, *waves* selects what is served, not\n"
                    "    what the factors are estimated from: they read every\n"
                    "    wave, so the result is the all-waves result restricted\n"
                    "    to *waves*, and a cold call builds every wave of\n"
                    "    ``food_acquired`` (GH #1487).\n"
                )
            if name in {'food_expenditures', 'food_quantities'}:
                doc_parts.append(
                    "period : {'day', 'week', 'month', 'year'}, optional\n"
                    "    Rescale each wave from the window its survey recorded\n"
                    "    to this one (``month`` = 365.25/12 days, ``year`` =\n"
                    "    365.25): value x period_days / exposure_days, where\n"
                    "    exposure is ``recall_days * n_asks`` from\n"
                    "    ``ll.recall()`` -- or the column's own count where the\n"
                    "    record has ``n_asks_by_column`` (Burkina Faso 2014\n"
                    "    quantities: 1 ask of 4).  Default ``None`` returns the recorded\n"
                    "    window unchanged.  Raises ``PeriodUnavailableError``\n"
                    "    (a ``ValueError``) naming every wave whose window is\n"
                    "    not established -- not recorded, a weak rung, or\n"
                    "    varying within the wave -- and the waves that do\n"
                    "    convert (pass them as ``waves=``); ``Feature`` drops\n"
                    "    only the unknown waves, with one warning and\n"
                    "    ``attrs['period_unavailable']``.  The conversion is\n"
                    "    recorded on ``attrs['period']``. Where ``food_acquired``\n"
                    "    retains visits, ``shortfall`` counts households with\n"
                    "    fewer visits carrying a finite, nonzero value than\n"
                    "    declared. It uses all acquisition sources, even for\n"
                    "    purchases alone. A visit with only a gift value counts\n"
                    "    for expenditure. A visit with no qualifying value can\n"
                    "    look missed. The proxy never changes the exposure.\n"
                    "    GH #851; see ``docs/guide/recall.md``.\n"
                    "    ``food_prices`` refuses it: a price is not a flow.\n"
                )
            if name in self._ROSTER_DERIVED:
                doc_parts.append(
                    "age_cuts : tuple of positive numbers, optional\n"
                    "    Interior breakpoints between age buckets, passed to\n"
                    "    :func:`lsms_library.transformations.roster_to_characteristics`.\n"
                    "    Partitions ages into ``len(age_cuts) + 1`` half-open\n"
                    "    buckets ``[0, c_0), [c_0, c_1), ..., [c_{n-1}, inf)``.\n"
                    "    Defaults to ``(4, 9, 14, 19, 31, 51)``, producing the\n"
                    "    compact labels ``00-03``, ``04-08``, …, ``51+``.\n"
                    "    Fractional breakpoints (e.g. ``(0.5, 1, 5)``) are\n"
                    "    allowed and trigger explicit ``[lo, hi)`` labels.\n"
                    "\n"
                    "A member whose age is unknown is in no bucket and not in\n"
                    "``log HSize``.  ``attrs['unknown_age_members']`` counts them by\n"
                    "country and wave, an ``UnknownAgeWarning`` says so, and\n"
                    ":func:`lsms_library.unknown_age_audit.unknown_age_reports` lists\n"
                    "the households (fatal under ``LSMS_AGE_STRICT=1``).  A member\n"
                    "with an age and no sex is left out too, and is not counted\n"
                    "there.  GH #2023.\n"
                )
            if is_monetary_table(name, self.name):
                doc_parts.append(
                    "currency : {'index', 'column'}, optional\n"
                    "    Attach the ISO 4217 currency code (resolved per wave,\n"
                    "    e.g. UGX, NGN, XOF; GhanaLSS 2005-06 -> GHC vs 2016-17\n"
                    "    -> GHS) to this monetary table.  ``'index'`` appends a\n"
                    "    ``currency`` index level; ``'column'`` adds a column.\n"
                    "    Defaults to ``None`` (omit) for single-country calls;\n"
                    "    ``Feature(...)`` defaults to ``'index'``.  See\n"
                    "    :func:`lsms_library.currency.attach_currency`.\n"
                )
                doc_parts.append(
                    "numeraire : str, optional\n"
                    "    Convert the monetary columns to a comparable basis -- a\n"
                    "    target column of ``conversion_factors.org`` (e.g.\n"
                    "    ``'PPP-2017'``, ``'FX'``, ``'USD-real-2017'``).  Mutually\n"
                    "    exclusive with ``currency``.  Pre-reform redenomination\n"
                    "    waves convert on contemporaneous old-currency rows; a\n"
                    "    country or date absent from the factor table, or a\n"
                    "    blank cell, yields ``NA`` with a warning.  See\n"
                    "    :func:`lsms_library.conversion.convert`.\n"
                )
            if name == 'food_expenditures':
                doc_parts.append(
                    "\nPurchase coverage (GH #1985)\n"
                    "----------------------------\n"
                    "For every basis, count purchase evidence on the input\n"
                    "acquisitions before filtering or grouping. Inspect a\n"
                    "Country or Feature result with\n"
                    "``p = df.attrs['food_purchase_coverage'][country][wave]``\n"
                    "and ``r = p['roles']['purchased']``. For example, divide\n"
                    "``r['households_with_payment_and_gap']`` by\n"
                    "``r['households_with_payment']`` when the latter is positive\n"
                    "to find the share of paying households with partial bills.\n"
                    "These counts describe the amounts in food_acquired. They\n"
                    "can include earlier estimates. Check Derivation where\n"
                    "available before using a payment as independent evidence.\n"
                    "\n"
                    "``input_blank`` and ``input_zero`` count all such purchase\n"
                    "amounts. A gap requires a positive finite quantity with\n"
                    "one of those amounts, counted by ``positive_quantity_blank``\n"
                    "or ``positive_quantity_zero``. A missing unit can still\n"
                    "have a quantity. Money-only ``Value`` rows count separately\n"
                    "under ``value_only``. A positive payment counts even if\n"
                    "the quantity is missing. ``gap_derivations`` tallies each\n"
                    "producer rule recorded on a gap, so counts can overlap.\n"
                    "\n"
                    "``households_with_gap_and_no_payment`` counts households\n"
                    "with a gap and no positive purchase payment. See also\n"
                    "``households_with_purchases_and_no_payment`` and\n"
                    "``households_without_purchase_rows``. Household counts use\n"
                    "known IDs in the wave's acquisitions. They exclude anyone\n"
                    "absent from those inputs. An accepted wave can have\n"
                    "``p['result'] == 'no_expenditure_rows'`` even with evidence\n"
                    "of purchases. This report changes no payments.\n"
                    "\nPurchase-gap valuation (GH #2147)\n"
                    "---------------------------------\n"
                    "``valuation='purchase_gap_median'`` is opt-in and works under\n"
                    "either basis. It values a purchased acquisition with a\n"
                    "positive finite quantity, an identified unit and a blank or\n"
                    "zero amount at the median unit price that at least three\n"
                    "other households paid for the same food, unit and wave. It\n"
                    "tries the cluster ``v``, then ``District`` (keyed with its\n"
                    "``Region``) and ``Region`` where ``cluster_features``\n"
                    "carries them, then the country. Above the cluster a cell\n"
                    "pools the survey's passes and components. The rung runs\n"
                    "on ``v`` and the national step, with a warning, only\n"
                    "where the country declares no ``cluster_features`` or a\n"
                    "source file it needs is not held (``FileNotFoundError``).\n"
                    "Any other failure to build ``cluster_features`` raises\n"
                    "(GH #2157), including a source that cannot be fetched\n"
                    "(offline, for instance) and a failing script behind a\n"
                    "table built by one (its ``make`` subprocess raises\n"
                    "``CalledProcessError``).\n"
                    "Every step needs the three households, the national one\n"
                    "included; a gap that no step serves stays unvalued. A gap\n"
                    "whose quantity Site Q flags as implausibly high or low is\n"
                    "also left unvalued, and counted per tail in\n"
                    "``attrs['valuation_sources']``\n"
                    "(``purchase_gaps_quantity_implausibly_high`` and ``_low``).\n"
                    "Gaps in a unit recorded only as \"other\" stay unvalued\n"
                    "(``purchase_gaps_unit_catch_all``). Purchases in such units\n"
                    "do not contribute to median prices (issue 2457).\n"
                    "A purchase whose quantity Site Q flags, amounts estimated\n"
                    "from other households, flagged quantities, withheld values\n"
                    "and filled amounts never serve as prices.  Since 2026-12-20\n"
                    "the non-purchase rungs ``median_price`` and ``own_price``\n"
                    "use the same donor rule (GH #2084), and\n"
                    "``attrs['valuation_prior_donors']`` counts what they\n"
                    "withheld.  Since 2026-12-21 they also leave a produced or\n"
                    "gifted acquisition unvalued when Site Q flags its own\n"
                    "quantity, and count it per tail in\n"
                    "``attrs['valuation_sources']``\n"
                    "(``candidates_quantity_implausibly_high`` and ``_low``)\n"
                    "and ``attrs['valuation_withheld_candidates']``.\n"
                    "Accuracy is measured on EHCVM rounds only (Burkina Faso,\n"
                    "Mali, Niger), through this rung with a fifth of households\n"
                    "held out: about 76% of cluster prices, 64% of district, 58%\n"
                    "of region and 45% of national ones fall within x1.25 of the\n"
                    "held-out purchase's own price.\n"
                    "\n"
                    "Such a result carries ``Filled_v``, ``Filled_District``,\n"
                    "``Filled_Region`` and ``Filled_national``: the part of each\n"
                    "row's ``Expenditure`` filled at that step, 0 elsewhere.\n"
                    "``Expenditure - Filled_national`` drops the national fills.\n"
                    "Subtracting every ``Filled_`` column gives the amount the\n"
                    "call returns without this rung (0, up to float rounding of\n"
                    "about 1e-10 under ``period='year'``, for a row that exists\n"
                    "only because of a fill). The columns follow ``period=``,\n"
                    "``labels=`` and ``numeraire=``. Without the rung no such\n"
                    "column appears. ``attrs['valuation_purchase_gaps']`` gives\n"
                    "rows and amounts per step, and each wave's purchase\n"
                    "coverage gains an ``after_valuation`` block counting fills,\n"
                    "the gaps left blank for their quantity, and the households\n"
                    "whose gaps are all filled.\n"
                    "``attrs['derivations']`` lists\n"
                    "``::food_expenditures::purchase-gap-median`` on these calls\n"
                    "only; ``derivation_inputs`` of that key returns the rows\n"
                    "filled in this process, or in one wave with ``wave=``.\n"
                    "\nTotal-basis coverage (GH #828)\n"
                    "------------------------------\n"
                    "Explicit ``basis='total'`` keeps all available values. In a\n"
                    "reviewed wave (the registry in\n"
                    "``lsms_library/_food_expenditure_coverage.py``), a gap is a\n"
                    "positive finite quantity of own production or gifts,\n"
                    "excluding value-only rows, whose input value was missing\n"
                    "and remains so after any requested valuation. A quantity\n"
                    "can be positive even when its unit is unknown. If any such\n"
                    "gap remains in the accepted scopes of a ``Country`` or\n"
                    "``Feature`` call, it emits one\n"
                    "``lsms_library.errors.FoodExpenditureCoverageWarning`` and adds\n"
                    "``attrs['food_expenditure_coverage'][country][wave]``. The\n"
                    "report includes the accepted, reviewed observations from\n"
                    "that call, even those with no gap. Without a remaining gap\n"
                    "the call adds neither the attr nor the warning.\n"
                    "\n"
                    "Both price rules require a positive finite quantity and\n"
                    "an identified unit for the purchase and the recipient.\n"
                    "A blank or missing unit, ``Unknown``, ``Manquant``, ``---``\n"
                    "and ``Value`` cannot establish a match. Reported payments\n"
                    "remain available. In a valued Country result,\n"
                    "``attrs['valuation_sources']`` counts unvalued inputs\n"
                    "without a usable quantity (``candidates_without_quantity``).\n"
                    "Among rows with a usable quantity, it counts exclusions\n"
                    "for unit alone in ``candidates_without_unit`` and\n"
                    "``purchases_without_unit``.\n"
                    "``median_price`` and ``purchase_gap_median`` skip donors and\n"
                    "recipients in a unit recorded only as \"other\". The label\n"
                    "does not establish a common size across households.\n"
                    "``purchases_unit_catch_all`` counts paid purchases in these\n"
                    "units and ``candidates_unit_catch_all`` counts potential\n"
                    "recipients of ``median_price``. ``own_price`` can still use a\n"
                    "household's own eligible purchases.\n"
                    "\n"
                    "``roles`` entries for ``produced`` and ``inkind`` give the\n"
                    "reviewed source and counts of acquisition rows,\n"
                    "input values present (including explicit zeros), input zeros,\n"
                    "observed missing inputs, rows imputed (including a separate\n"
                    "count from input zeros), and rows still unvalued.\n"
                    "Counts are at harmonized acquisition grain, before zeros and\n"
                    "nulls are omitted or expenditures are summed. They do not give\n"
                    "response rates. An absent role is not an unasked question.\n"
                    "A wave may have counts but ``result='no_expenditure_rows'``;\n"
                    "this does not mean the wave was period-converted. Failed or\n"
                    "rejected results are not covered, including when period\n"
                    "degradation drops the whole country. An acquisition input\n"
                    "with no identifiable rows does not establish a zero gap.\n"
                    "The source's ``value_question`` is ``'not_asked'`` where the\n"
                    "wave's questionnaire was read and has no money field for the\n"
                    "role, and ``'no_released_value_field'`` where only the\n"
                    "released file was read; the latter does not say whether the\n"
                    "question was asked.\n"
                    "A wave built from several released files lists them all in\n"
                    "``file``; where those files are different forms with their own\n"
                    "variable names (Tanzania 2020-21, J1 and J1A), ``section`` and\n"
                    "``quantity_field`` are lists parallel to ``file``.\n"
                    "\n"
                    "Default or explicit purchased basis, waves without reviewed\n"
                    "sources, alternate config trees, unchecked cache mode and\n"
                    "legacy expenditure builds do not report coverage. Neither\n"
                    "does the standalone ``food_expenditures_from_acquired``\n"
                    "transform, which takes a frame without source provenance.\n"
                )
            method.__doc__ = "".join(doc_parts)
            method.__name__ = name
            method.__qualname__ = f"Country.{name}"
            method.__module__ = self.__class__.__module__
            # Mark the call depth (GH #942) so the tables this method fetches
            # INTERNALLY -- the v-join's `sample()`, the market / location /
            # valuation lookups -- do not report on waves the caller did not
            # ask for.  `functools.wraps` carries the name and doc set above.
            method = outermost_call(_build_turns.table_call(method))
            # GH #1983: source reads made while this table is served file their
            # missing-code reports under it.
            method = _missing_codes.table_scope(self.name, name)(method)
            # Cache on the instance so repeated lookups return the same object
            # and IPython's pinfo can find it reliably.
            try:
                object.__setattr__(self, name, method)
            except (AttributeError, TypeError):
                pass
            return method
        if name == 'crop_expenditures':
            raise AttributeError(_crop_expenditures.unsupported(self.name))
        raise AttributeError(f"'{self.__class__.__name__}' object has no attribute '{name}'")

    def __dir__(self):
        """Extend dir() to include dynamically generated table methods.

        IPython's ``?`` operator and tab completion rely on ``dir()`` to
        discover attributes.  Without this override, methods generated by
        ``__getattr__`` are invisible to introspection tools even though they
        work fine when called directly.
        """
        base = list(super().__dir__())
        dynamic = (
            list(self.data_scheme)
            + list(self._FOOD_DERIVED.keys())
            + list(self._ROSTER_DERIVED.keys())
            + list(self._DEPRECATED.keys())
        )
        return base + [n for n in dynamic if n not in base]
    
    def test_all_data_schemes(self, waves: list[str] | None = None) -> dict[str, str]:
        """
        Test whether all method_names in obj.data_scheme can be successfully built.
        Falls back to Makefile if not in data_scheme.
        """
        all_methods = set(self.data_scheme)
        print(f"Testing all methods in {self.name} data scheme: {sorted(all_methods)}")

        failed_methods = {}
        
        for method_name in sorted(all_methods):
            # Skip deprecated tables: they are handled by the _DEPRECATED shim
            # and should not be built as normal data_scheme entries.
            if method_name in self._DEPRECATED:
                print(f"\n>>> Skipping deprecated method: {method_name}")
                continue
            print(f"\n>>> Testing method: {method_name}")
            try:
                # Crop costs are calculated by the public method from several
                # tables. There is no stored crop_expenditures table to build.
                if method_name == _crop_expenditures.TABLE:
                    df = self.crop_expenditures(waves=waves)
                else:
                    df = self._serve_with_proven_empty_visits(waves, method_name)

                # If it's JSON, it'll return a dict
                if isinstance(df, dict):
                    print(f"Loaded JSON for {method_name}: {len(df)} entries")
                elif isinstance(df, pd.DataFrame):
                    if df.empty:
                        print(f"Empty DataFrame for {method_name}")
                    else:
                        print(f"DataFrame loaded for {method_name}: {df.shape}")
                else:
                    print(f"❓ Unexpected return type for {method_name}: {type(df)}")
            except Exception as e:  # broad catch intentional: diagnostic method
                print(f"Failed to load {method_name}: {e!r}")
                failed_methods[method_name] = str(e)

        print("\n=== Summary ===")
        if failed_methods:
            print(f"{len(failed_methods)} methods failed:")
            for method, error in failed_methods.items():
                print(f" - {method}: {error}")
        else:
            print("All methods loaded successfully!")

        return failed_methods



def _declared_index_levels(schema_entry: dict[str, Any] | None) -> list[str]:
    """Parse the declared index metadata from a data scheme entry."""
    if not schema_entry:
        return []

    declared_levels: Iterable[str] | None = schema_entry.get("index")
    if isinstance(declared_levels, str):
        cleaned = declared_levels.strip()
        if cleaned.startswith("(") and cleaned.endswith(")"):
            cleaned = cleaned[1:-1]
        declared_levels = [token.strip() for token in cleaned.split(",") if token.strip()]
    if not declared_levels:
        return []

    return [str(level) for level in declared_levels]


_SCHEME_DTYPE_MAP = {
    'bool': pd.BooleanDtype(),
    'int': pd.Int64Dtype(),
    'float': pd.Float64Dtype(),
    'str': pd.StringDtype(),
    'string': pd.StringDtype(),
    'datetime': 'to_datetime',
    'date': 'to_datetime',
    'timestamp': 'to_datetime',
}

# Maps string representations of booleans to Python booleans.
# Needed because ``local_tools.to_parquet`` stringified every object column
# before GH #2012, so a Python-bool column with a null in it (object dtype)
# was written as the text 'True' / 'False' -- pyarrow itself would have kept
# the bools.  Since #2012 such a column is written as ``boolean``, but cached
# parquets written before it, and sources that carry the words as text,
# still arrive as strings.  pd.to_numeric('True') returns NaN, so naive
# numeric coercion silently wipes every value.
_STR_TO_BOOL: dict[str, bool] = {
    'True': True, 'False': False,
    'true': True, 'false': False,
    '1': True,    '0': False,
    'yes': True,  'no': False,
    'Yes': True,  'No': False,
    'YES': True,  'NO': False,
}


def _coerce_to_boolean(series: pd.Series) -> pd.Series:
    """Safely cast *series* to nullable BooleanDtype.

    Handles three source formats produced by the YAML build path:

    * Object-dtype with Python bool or string values  (``'True'``/``'False'``)
      — these are what pyarrow writes when a YAML mapping returns Python
      booleans into an ``object`` column.
    * Numeric (int/float 0/1) — legacy scripts that stored 0/1 integers.
    * Already-boolean — passthrough with a cheap re-cast.
    """
    if pd.api.types.is_bool_dtype(series) or isinstance(series.dtype, pd.BooleanDtype):
        return series.astype(pd.BooleanDtype())
    if pd.api.types.is_object_dtype(series) or pd.api.types.is_string_dtype(series):
        mapped = series.map(
            lambda x: _STR_TO_BOOL.get(str(x), None) if pd.notna(x) else None
        )
        return mapped.astype(pd.BooleanDtype())
    # numeric (int/float) path
    return pd.to_numeric(series, errors='coerce').astype(pd.BooleanDtype())

_SCHEME_SKIP_KEYS = frozenset({'index', 'materialize', 'backend'})


@lru_cache(maxsize=1)
def _load_kinship_map() -> dict[str, tuple[int, int, str]]:
    """Load the kinship dictionary from kinship.yml.

    Returns a dict mapping relationship label strings to
    ``(Generation, Distance, Affinity)`` tuples.
    """
    kinship_path = files("lsms_library") / "categorical_mapping" / "kinship.yml"
    with open(kinship_path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f)
    return {label: tuple(vals) for label, vals in data.items()}


def _expand_kinship(df: pd.DataFrame, *, roster_country: str | None = None) -> pd.DataFrame:
    """Expand a Relationship column into Generation, Distance, Affinity.

    Uses the dictionary in ``categorical_mapping/kinship.yml`` except for
    confirmed roster-specific labels, which require both country and row wave.
    Unrecognised labels produce NA values and a warning listing the
    unknown strings so they can be added to kinship.yml.

    Vectorized implementation: uses pd.Series.map() over the whole column
    instead of a row-by-row Python loop.
    """
    if "Relationship" not in df.columns:
        return df

    kinship = _load_kinship_map()

    # Exact-match NA sentinels.  Do NOT lowercase-fold: "Nan" is British
    # English for grandmother in some contexts.  Explicit kinship.yml
    # mappings are checked FIRST, so if a survey legitimately uses "Nan"
    # as a label, adding it to kinship.yml overrides this sentinel list.
    _NA_SENTINELS = frozenset(('', '<NA>', 'nan', 'Nan', 'NaN', 'NAN', 'None', 'NaT'))

    # Cast to nullable string so pd.NA propagates through .str accessors.
    rel_str = df["Relationship"].astype("string")

    stripped = rel_str.str.strip()
    titled = stripped.str.title()

    # Try title-case first, fall back to raw stripped (mirrors original logic).
    mapped = titled.map(kinship).fillna(stripped.map(kinship))

    # GH #1102: IHS2 b04 and UNHS h2q5 separately released an explicit
    # non-relative and this bare residual. The residual determines no component.
    scope = {
        "Malawi": ("2004-05", "Other"),
        "Uganda": ("2005-06", "other"),
    }.get(roster_country)
    if scope is not None and "t" in df.index.names:
        wave, label = scope
        match = (df.index.get_level_values("t") == wave) & rel_str.eq(label).fillna(False)
        # Store a matched tuple, not a missing lookup (which would warn).
        mapped.loc[match] = rel_str.loc[match].map({label: (None, None, None)}).to_numpy()

    def _component(series, i):
        return series.map(lambda x: x[i] if isinstance(x, (list, tuple)) else pd.NA)

    df = df.copy()
    df["Generation"] = pd.array(_component(mapped, 0), dtype=pd.Int64Dtype())
    df["Distance"]   = pd.array(_component(mapped, 1), dtype=pd.Int64Dtype())
    df["Affinity"]   = pd.array(_component(mapped, 2), dtype=pd.StringDtype())

    # Preserve original Relationship string for mapped rows; NA for sentinels
    # and true NAs; original value for unknowns (consistent with old behaviour).
    is_sentinel = stripped.isin(_NA_SENTINELS) & mapped.isna()
    rel_out = rel_str.where(~is_sentinel, pd.NA)
    df["Relationship"] = pd.array(rel_out, dtype=pd.StringDtype())
    # Keep Relationship alongside the decomposed columns — the analyst
    # can see both the original survey label and the structured kinship.

    # Warn on unknowns (non-sentinel, unmapped, non-NA).
    unknown_mask = mapped.isna() & ~is_sentinel & rel_str.notna()
    unknown = set(stripped[unknown_mask].dropna().unique().tolist())
    if unknown:
        warnings.warn(
            f"Unknown relationship labels (add to kinship.yml): "
            f"{sorted(unknown)}",
            stacklevel=2,
        )

    return df


# Historical hardcoded _no_v_join set (pre-GH-#436, code/config separation).
# Used as a fallback if data_info.yml cannot be read or omits the declarative
# "Join v from sample" section, so the framework never silently starts
# fabricating v on tables that never carried it.
_NO_V_JOIN_FALLBACK = frozenset({
    'sample', 'cluster_features', 'panel_ids', 'updated_ids',
    'shocks', 'assets', 'livestock', 'income',
})


def _compute_no_v_join(data: dict) -> frozenset[str]:
    """Pure helper: derive the no-v-join set from a parsed data_info.yml dict.

    A table is skipped when its canonical index (``Index Info > index_info``)
    omits ``v``, or when it is listed under ``Join v from sample > skip_extra``.
    Returns :data:`_NO_V_JOIN_FALLBACK` when the ``Join v from sample`` section
    is absent (version skew against an older/foreign data_info.yml), so v-join
    is never silently re-enabled on a table that never carried it.
    """
    section = data.get("Join v from sample") if isinstance(data, dict) else None
    if not isinstance(section, dict):
        return _NO_V_JOIN_FALLBACK
    skip: set[str] = set()
    index_info = (data.get("Index Info", {}) or {}).get("index_info", {}) or {}
    for table, spec in index_info.items():
        if not isinstance(spec, str):
            continue
        # Strip exactly one surrounding paren pair (mirrors
        # feature._canonical_index_levels) so a level name containing a paren
        # is not mangled, then split on commas into whole level tokens.
        cleaned = spec.strip()
        if cleaned.startswith("(") and cleaned.endswith(")"):
            cleaned = cleaned[1:-1]
        levels = [tok.strip() for tok in cleaned.split(",") if tok.strip()]
        if "v" not in levels:
            skip.add(table)
    skip.update(str(t) for t in (section.get("skip_extra") or []))
    return frozenset(skip)


@lru_cache(maxsize=1)
def _no_v_join_tables() -> frozenset[str]:
    """Tables that ``_finalize_result`` must NOT join ``v`` onto.

    Declarative source: ``lsms_library/data_info.yml`` (see
    :func:`_compute_no_v_join`).  Falls back to the historical hardcoded set
    (:data:`_NO_V_JOIN_FALLBACK`) when the file is missing or malformed.
    """
    try:
        info_path = files("lsms_library") / "data_info.yml"
        with open(info_path, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f) or {}
        return _compute_no_v_join(data)
    except Exception:
        return _NO_V_JOIN_FALLBACK


def _parse_index_info(data: dict) -> dict[str, list[str]]:
    """``Index Info > index_info`` as ``{table: [level, ...]}``.

    Pure parsing -- the same paren/comma shape :func:`_compute_no_v_join`
    reads, factored so the Site-I audit (GH #847) and the v-join set never
    disagree on what the canonical index of a table *is*.  Tables without a
    string entry are skipped.
    """
    out: dict[str, list[str]] = {}
    if not isinstance(data, dict):
        return out
    specs = (data.get("Index Info", {}) or {}).get("index_info", {}) or {}
    for table, spec in specs.items():
        if not isinstance(spec, str):
            continue
        cleaned = spec.strip()
        if cleaned.startswith("(") and cleaned.endswith(")"):
            cleaned = cleaned[1:-1]
        levels = [tok.strip() for tok in cleaned.split(",") if tok.strip()]
        if levels:
            out[str(table)] = levels
    return out


@lru_cache(maxsize=1)
def _canonical_index_level_aliases() -> dict[str, dict[str, str]]:
    """Per-table ``level_aliases`` from ``data_info.yml``: ``{table: {alias: canonical}}``.

    Read once with the canonical levels so a country that spells an axis by
    its alias (Uganda's ``plot`` for the canonical ``plot_id``, or ``crop``
    for ``j``) is still checked under the name its frame carries.
    """
    try:
        info_path = files("lsms_library") / "data_info.yml"
        with open(info_path, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f) or {}
        aliases = ((data.get("Index Info", {}) or {}).get("level_aliases")
                   or {})
        return {str(t): {str(a): str(c) for a, c in m.items()}
                for t, m in aliases.items() if isinstance(m, dict)}
    except Exception:
        return {}


@lru_cache(maxsize=1)
def _canonical_index_levels() -> dict[str, list[str]]:
    """The canonical per-table index from ``data_info.yml`` (Index Info).

    Deliberately separate from the country's ``data_scheme.yml``: the scheme
    declares what the country EMITS (Uganda's ``crop_production`` spells the
    plot axis ``plot``, no ``v``), while the served frame carries the v-joined,
    aliased canonical index.  The null-index audit (GH #847) reads both --
    the scheme's own list plus the canonical one -- so a level that exists
    under either spelling is still named on the frame it reaches.  Returns
    ``{}`` when the file is unreadable, matching the v-join fallback's
    "never invent a declaration" posture.
    """
    try:
        info_path = files("lsms_library") / "data_info.yml"
        with open(info_path, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f) or {}
        return _parse_index_info(data)
    except Exception:
        return {}


@lru_cache(maxsize=1)
def _load_canonical_spellings() -> dict[str, dict[str, dict[str, str]]]:
    """Load spelling maps from data_info.yml Columns section.

    Returns ``{table: {column: {variant: canonical}}}`` built from the
    ``spellings`` inverse dictionaries.
    """
    info_path = files("lsms_library") / "data_info.yml"
    with open(info_path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f)

    result: dict[str, dict[str, dict[str, str]]] = {}
    for table, cols in data.get("Columns", {}).items():
        for col, meta in cols.items():
            if not isinstance(meta, dict):
                continue
            spellings = meta.get("spellings")
            if not spellings:
                continue
            variant_map: dict[str, str] = {}
            for canonical, variants in spellings.items():
                for v in (variants or []):
                    variant_map[v] = canonical
            if variant_map:
                result.setdefault(table, {})[col] = variant_map
    return result


def _enforce_canonical_spellings(df: pd.DataFrame, method_name: str) -> pd.DataFrame:
    """Replace variant spellings with canonical forms per data_info.yml.

    Looks up the ``spellings`` dictionaries for the table being loaded
    and applies them to matching columns.
    """
    all_spellings = _load_canonical_spellings()
    table_spellings = all_spellings.get(method_name, {})
    for col, variant_map in table_spellings.items():
        if col in df.columns:
            if hasattr(df[col], "cat"):
                df[col] = df[col].astype("string").replace(variant_map)
            else:
                df[col] = df[col].replace(variant_map)
        elif isinstance(df.index, pd.MultiIndex) and col in df.index.names:
            df = df.rename(index=variant_map, level=col)
    return df


@lru_cache(maxsize=1)
def _load_rejected_column_spellings() -> dict[str, str]:
    """Load the ``Rejected Spellings`` table from ``data_info.yml``.

    Returns ``{rejected_substring: canonical_substring}`` — e.g.
    ``{"Effected": "Affected"}``.  Applied to **column names**, not values.
    """
    info_path = files("lsms_library") / "data_info.yml"
    with open(info_path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f)
    return data.get("Rejected Spellings", {}) or {}


def _enforce_rejected_column_spellings(df: pd.DataFrame) -> pd.DataFrame:
    """Rename DataFrame columns that contain a rejected spelling substring.

    Uses the ``Rejected Spellings`` section of ``data_info.yml`` to replace
    substrings in column names — e.g. ``EffectedIncome`` → ``AffectedIncome``.
    """
    rejected = _load_rejected_column_spellings()
    if not rejected:
        return df
    rename_map: dict[str, str] = {}
    for col in df.columns:
        new_col = col
        for bad, good in rejected.items():
            if bad in new_col:
                new_col = new_col.replace(bad, good)
        if new_col != col:
            rename_map[col] = new_col
    if rename_map:
        df = df.rename(columns=rename_map)
    return df


# GH #1045: ``DatetimeCoercionWarning`` / ``DatetimeAmbiguityWarning`` and the
# year-last regex moved to ``datetime_parse`` (the build-time parser shares the
# evidence rule); imported above, so ``country.DatetimeCoercionWarning`` still
# resolves.


def _to_datetime_mixed(s: pd.Series, *, where: str, dayfirst: bool = False,
                       **meta) -> pd.Series:
    """``to_datetime(format='mixed')``, but a mixed-timezone column WARNS.

    pandas raises ``ValueError('Mixed timezones detected')`` when offset-aware
    and naive values share a column.  The enforcers catch ``ValueError`` and
    serve the column as unconverted strings; that is kept, but it is no
    longer silent.
    """
    try:
        return pd.to_datetime(s, errors='coerce', format='mixed',
                              dayfirst=dayfirst)
    except ValueError as exc:
        if 'timezone' in str(exc).lower():
            warnings.warn(DatetimeCoercionWarning(
                f"{where}: mixes timezone-aware and naive (or differently "
                f"offset) values; served as unconverted strings ({exc}).",
                **meta), stacklevel=4)
        raise


def _coerce_datetime_column(s: pd.Series, *, country: str | None = None,
                            table: str | None = None,
                            column: str | None = None) -> pd.Series:
    """Parse a declared ``datetime`` column, element by element (GH #798).

    ``pd.to_datetime(s, errors='coerce')`` infers ONE format from the first
    parseable value and nulls every value written another way.  A warm
    L2-country parquet concatenates waves before this cast runs, so a country
    whose waves spell timestamps differently lost whole waves: Mali's EAC-I
    ``YYYY-MM-DD HH:MM:SS`` next to EHCVM ``YYYY-MM-DD`` (24,939 -> 12,194
    rows), Tanzania's UPD space-separated stamps next to 2019-20/2020-21 ISO
    ``T`` stamps (22,427 -> 16,534) -- and ``dropna(how='all')`` then deleted
    the rows.  ``format='mixed'`` parses each value on its own; on the warm
    corpus it changes no value in any other country (all 27 ``interview_date``
    parquets compared; columns already ``datetime64`` pass through, Liberia's
    ``[ms]`` resolution included).

    A value that was a non-blank string before and is ``NaT`` after is
    COUNTED and reported with :class:`DatetimeCoercionWarning` -- never
    silently nulled.  The served value is still ``NaT`` (no guessing).

    Year-first strings (every stored string column in the corpus today) are
    parsed per value.  Two cases are handled separately (@ligon 2026-10-18):

    1. *Year-last numeric dates* (``d/m/Y`` or ``m/d/Y``).  Read on its own,
       ``['13/01/2019', '05/01/2019']`` would come back 13 Jan and **1 May**
       -- two conventions in one column, nothing ``NaT``, no warning.  So the
       order is settled per wave ``t`` (whole column if there is no ``t``
       level) from the data: day-first when some value's first field exceeds
       12 and no second field does, month-first the other way round.  With
       no such evidence, or with both, the group is served ``NaT`` and
       :class:`DatetimeAmbiguityWarning` names it.  It is never guessed.
    2. *Mixed timezone offsets.*  An offset-aware value next to a naive one
       makes ``to_datetime(format='mixed')`` raise ``ValueError('Mixed
       timezones detected')``.  The column is still served as its unconverted
       strings (both enforcers catch ``ValueError``), but a
       :class:`DatetimeCoercionWarning` now says so.

    The durable fix for either is to parse the date at build time, in the
    wave, where its format is known, and cache a ``datetime64`` column.
    """
    where = '/'.join(x for x in (country, table, column) if x) or 'datetime column'
    meta = dict(country=country, table=table, column=column)
    if pd.api.types.is_datetime64_any_dtype(s.dtype):
        # GH #1045: a column parsed at build time arrives as datetime64 and is
        # served exactly as the parquet stores it -- no re-parse, no
        # resolution change.
        return s
    if s.empty or s.isna().all():
        # GH #1225, #2471: an empty or entirely null non-date input has
        # no resolution to preserve. Use the build parser's microseconds.
        # This includes text from a pooled cache, restricted to a wave
        # without this column. Already typed dates still pass through above.
        out = pd.Series(index=s.index, name=s.name, dtype='datetime64[us]')
        out.attrs = s.attrs.copy()
        return out
    was_str = s.map(lambda x: isinstance(x, str) and x.strip() != '',
                    na_action='ignore').fillna(False).astype(bool)
    if _datetime_parse.READ_CAST_WARNS_ON_STRINGS and bool(was_str.any()):
        # GH #1045 work queue: a string reaching the read-time cast is a wave
        # that does not parse its dates at build time yet.  OFF until the
        # string-storing countries are migrated (datetime_parse docstring).
        n_str = int(was_str.sum())
        warnings.warn(DatetimeStringAtReadWarning(
            f"{where}: the read-time cast received {n_str} string value(s) "
            f"(e.g. {list(pd.unique(s[was_str].astype(str))[:3])}); declared "
            f"datetime columns should be parsed at build time with "
            f"local_tools.parse_datetime (GH #1045).",
            count=n_str, examples=tuple(pd.unique(s[was_str].astype(str))[:3]),
            **meta), stacklevel=3)
    parts = s.where(was_str).astype(object).str.extract(_YEAR_LAST_DATE)
    year_last = was_str & parts[0].notna()
    out = _to_datetime_mixed(s.where(~year_last), where=where, **meta)
    unresolved = pd.Series(False, index=s.index)
    if year_last.any():
        # Settle day/month order per wave where the column carries t: two
        # waves may legitimately use different conventions.
        a = pd.to_numeric(parts[0], errors='coerce')
        b = pd.to_numeric(parts[1], errors='coerce')
        if 't' in (s.index.names or []):
            groups = s.index.get_level_values('t')
        else:
            groups = pd.Series(None, index=s.index, dtype=object)
        keys = pd.Series(groups, index=s.index).where(year_last)
        for wave in pd.unique(keys[year_last]):
            m = year_last & ((keys == wave) if pd.notna(wave) else keys.isna())
            day_ev, month_ev = bool((a[m] > 12).any()), bool((b[m] > 12).any())
            if day_ev != month_ev:
                out.loc[m] = _to_datetime_mixed(s[m], where=where,
                                                dayfirst=day_ev, **meta)
                continue
            reason = 'conflicting' if day_ev else 'ambiguous'
            unresolved |= m
            examples = tuple(pd.unique(s[m].astype(str))[:3])
            wtxt = f" in wave {wave}" if pd.notna(wave) else ""
            why = ("some values are day-first and some month-first"
                   if day_ev else
                   "no value has a day or month above 12 to settle the order")
            warnings.warn(DatetimeAmbiguityWarning(
                f"{where}: {int(m.sum())} year-last date(s){wtxt} have an "
                f"undecidable day/month order ({why}) and are served as NaT "
                f"(e.g. {list(examples)}).  Parse them at build time, where "
                f"the wave's format is known.",
                reason=reason, wave=wave if pd.notna(wave) else None,
                count=int(m.sum()), examples=examples, **meta),
                stacklevel=3)
    lost = was_str & out.isna() & ~unresolved
    n = int(lost.sum())
    if n:
        examples = tuple(pd.unique(s[lost].astype(str))[:3])
        warnings.warn(
            DatetimeCoercionWarning(
                f"{where}: {n} non-blank string value(s) "
                f"did not parse as a datetime and are served as NaT "
                f"(e.g. {list(examples)}).",
                country=country, table=table, column=column, count=n,
                examples=examples),
            stacklevel=3)
    return out


def _enforce_declared_dtypes(df: pd.DataFrame, scheme_entry: dict[str, Any], *,
                             country: str | None = None,
                             table: str | None = None) -> None:
    """Cast DataFrame columns to the types declared in data_scheme.yml.

    Modifies *df* in place.  List declarations (e.g. ``[Male, Female]``)
    are treated as constrained string columns and cast to ``StringDtype``;
    validation of the actual values is left to ``diagnostics._check_value_constraints``.
    """
    for col, declared_type in scheme_entry.items():
        if col in _SCHEME_SKIP_KEYS or col not in df.columns:
            continue
        try:
            if isinstance(declared_type, list):
                df[col] = df[col].astype(pd.StringDtype())
            elif isinstance(declared_type, str) and declared_type in _SCHEME_DTYPE_MAP:
                target = _SCHEME_DTYPE_MAP[declared_type]
                if target == 'to_datetime':
                    df[col] = _coerce_datetime_column(
                        df[col], country=country, table=table, column=col)
                elif (target == pd.Int64Dtype()
                      and _load_canonical_dtypes().get(table or '', {}).get(col) == 'float'):
                    # GH #2057: a country's ``int`` must not round a column the
                    # canonical schema declares ``float`` (household_roster
                    # ``Age``: 29 countries declare ``Age: int``, and rounding
                    # here destroyed the DOB-derived fractions before the
                    # canonical Float64 cast).  Keyed on the TABLE, so an
                    # ``int`` column of the same name elsewhere still rounds.
                    df[col] = pd.to_numeric(df[col], errors='coerce').astype(pd.Float64Dtype())
                elif target == pd.Int64Dtype():
                    # Round before casting so float values (e.g. 59.41 from
                    # age_handler) survive the safe-cast check.
                    df[col] = pd.to_numeric(df[col], errors='coerce').round().astype(target)
                elif target == pd.BooleanDtype():
                    # NOT pd.to_numeric: cached parquets store bools as the
                    # strings 'True'/'False', and pd.to_numeric('True') -> NaN
                    # would silently wipe every value (GH #386).
                    df[col] = _coerce_to_boolean(df[col])
                elif target == pd.Float64Dtype():
                    df[col] = pd.to_numeric(df[col], errors='coerce').astype(target)
                else:
                    df[col] = df[col].astype(target)
        except (ValueError, TypeError):
            pass  # best-effort; don't break loading


@lru_cache(maxsize=1)
def _load_canonical_dtypes() -> dict[str, dict[str, str]]:
    """Load column type declarations from data_info.yml Columns section.

    Returns ``{table: {column: type_str}}`` built from the ``type`` field of
    each column entry.  Only columns with an explicit ``type`` declaration are
    included.
    """
    info_path = files("lsms_library") / "data_info.yml"
    with open(info_path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f)

    result: dict[str, dict[str, str]] = {}
    for table, cols in data.get("Columns", {}).items():
        for col, meta in cols.items():
            if not isinstance(meta, dict):
                continue
            type_decl = meta.get("type")
            if type_decl and isinstance(type_decl, str):
                result.setdefault(table, {})[col] = type_decl
    return result


def _cast_declared_int_levels(df: pd.DataFrame, method_name: str) -> pd.DataFrame:
    """Serve an index level declared ``type: int`` as ``int64`` where lossless.

    GH #2031 (iii), ruling 2026-12-21.  ``data_info.yml`` declares the
    ``visit`` level ``int`` on ``interview_date`` and ``food_acquired``.  A
    cold read served ``interview_date``'s ``visit`` as nullable ``Int64``
    (``local_tools.melt_visit_intervals`` casts it so) while the parquet
    round trip serves ``int64``, so a country's first read and its repeat
    read differed in dtype.  This casts a nullable-integer level holding no
    missing value to ``int64``, the warm form; values are unchanged.  Any
    other level is left alone: one with a missing value keeps ``Int64``
    (NaN is not a violation of the contract, see the ``visit`` note in
    ``data_info.yml``), and a float, string or object level is not
    reinterpreted.  Read path only (called from ``_finalize_result``, which
    is in ``_build_registry._EXCLUDED_CALLABLES``), so no cache hash moves.
    """
    declared = {c for c, t in _load_canonical_dtypes().get(method_name, {}).items()
                if t == 'int'}
    names = list(df.index.names or [])
    targets = [k for k, n in enumerate(names) if n in declared]
    if not targets:
        return df
    index = df.index
    for k in targets:
        level = index.levels[k] if isinstance(index, pd.MultiIndex) else index
        if not (isinstance(level.dtype, pd.api.extensions.ExtensionDtype)
                and pd.api.types.is_integer_dtype(level.dtype)):
            continue
        if isinstance(index, pd.MultiIndex):
            if (index.codes[k] < 0).any():
                continue
            index = index.set_levels(level.astype('int64'), level=k)
        else:
            if index.hasnans:
                continue
            index = index.astype('int64')
    if index is df.index:
        return df
    out = df.set_axis(index, axis=0)
    out.attrs = dict(df.attrs)
    return out


def _enforce_canonical_dtypes(df: pd.DataFrame, method_name: str, *,
                              country: str | None = None) -> None:
    """Cast DataFrame columns to the types declared in data_info.yml Columns.

    Modifies *df* in place.  This runs after ``_enforce_declared_dtypes`` so
    the canonical schema (data_info.yml) wins over any country-level override
    (e.g. ``Age: int`` in 29 countries' data_scheme.yml is served Float64
    because data_info.yml declares ``Age: type: float``; since GH #2057 the
    first pass no longer rounds such a column, so the fractions survive).

    Non-numeric strings in int/float columns are coerced to ``pd.NA`` via
    ``pd.to_numeric(..., errors='coerce')`` before the dtype cast.
    """
    all_dtypes = _load_canonical_dtypes()
    table_dtypes = all_dtypes.get(method_name, {})
    for col, type_decl in table_dtypes.items():
        if col not in df.columns:
            continue
        if type_decl not in _SCHEME_DTYPE_MAP:
            continue
        target = _SCHEME_DTYPE_MAP[type_decl]
        try:
            if target == 'to_datetime':
                df[col] = _coerce_datetime_column(
                    df[col], country=country, table=method_name, column=col)
            elif target == pd.Int64Dtype():
                # Round before casting so that float ages like 59.41 (from
                # age_handler's date-arithmetic path) survive the safe-cast
                # check in pandas' IntegerArray.__from_sequence__.
                df[col] = pd.to_numeric(df[col], errors='coerce').round().astype(target)
            elif target == pd.BooleanDtype():
                # NOT pd.to_numeric: cached parquets store bools as the strings
                # 'True'/'False', and pd.to_numeric('True') -> NaN would
                # silently wipe every value (GH #386).
                df[col] = _coerce_to_boolean(df[col])
            elif target == pd.Float64Dtype():
                df[col] = pd.to_numeric(df[col], errors='coerce').astype(target)
            else:
                df[col] = df[col].astype(target)
        except (ValueError, TypeError):
            pass  # best-effort; don't break loading


# ---------------------------------------------------------------------------
# Sampling-weight scale harmonisation (read-path).
#
# THE PROBLEM.  `sample.weight` arrived on TWO incompatible scales and nothing
# in the returned frame said which.  Measured over the corpus (93 weighted
# (country, wave) cells in 31 countries): 13 cells ship weights already
# NORMALISED (within-wave mean 1.0000, so the column sums to the wave's
# household count) and 80 ship EXPANSION weights that sum to a national
# population (wave means 25.7 -> 8,659).  CotedIvoire mixes BOTH across its own
# waves -- 1985-89 LSMS `ALLWAITN` (~ N households) against 2018-19 EHCVM
# population-scaled -- so a user summing `weight` across that country's waves
# silently gets numbers three orders of magnitude apart.  GhanaLSS worked around
# the hazard by leaving four waves' weights NULL rather than mix types.
#
# THE RULE.  Divide each wave's weights by that wave's own mean over non-null
# values.  No threshold, no configuration, nothing to tune: a column that is
# already mean-1 is divided by 1.0000 and is unchanged, an expansion column
# becomes mean-1.  Deterministic and idempotent -- which matters, because
# `_join_v_from_sample` re-enters `sample()` while finalising other tables.
#
# WHY HERE AND NOT AT BUILD TIME.  The parquet keeps the RAW weights, so nothing
# is destroyed and a future `weights='expansion'` kwarg stays possible.  Placing
# it in `_finalize_result` also keeps the cache hash still: that method is in
# `_build_registry._EXCLUDED_CALLABLES` as read-path code, so the closure walk
# never descends into it and a helper reached only from it is invisible to
# `build_transforms_fingerprint`.  Measured: 0 of 50 probed
# `Country._table_cache_hash` values move.
#
# THE COST, STATED.  Within-wave normalisation means cross-wave pooling no
# longer reflects relative wave SIZES -- each wave contributes in proportion to
# its sample size, not its population.  That is fine for the stated use (we are
# not estimating population totals) and is already what the corpus does for the
# 13 normalised cells, but it is a real property, not a rounding detail.
# ---------------------------------------------------------------------------

#: Columns in ``sample`` that carry a sampling weight and are rescaled to
#: within-wave mean 1 at API time.  Each is normalised by *its own* non-null
#: mean: ``panel_weight`` is NaN for refreshment households in several
#: countries, and those rows must not drag the divisor down.
_SAMPLE_WEIGHT_COLUMNS: tuple[str, ...] = ('weight', 'panel_weight')


class WeightNormalisationWarning(UserWarning):
    """A wave's sampling weights could not be rescaled to mean 1.

    Raised when a ``(wave, column)`` group's non-null mean is zero, negative or
    non-finite -- dividing would emit ``inf`` or flip signs, so the group is
    left at its raw scale and said so out loud.  Also raised when negative
    weights are present at all, which is a data defect worth surfacing even
    where the group mean is positive and the rescale proceeds.
    """


def _normalise_sample_weights(df: pd.DataFrame,
                              country: str | None = None) -> pd.DataFrame:
    """Rescale ``weight`` / ``panel_weight`` to within-wave mean 1.

    For each ``t`` (wave) and each weight column independently, divide by that
    group's mean over **non-null** values.  Returns *df* (mutated in place, in
    the style of :func:`_enforce_canonical_dtypes`, so ``attrs`` -- notably
    ``id_converted`` -- is preserved by construction).

    Properties this relies on and the tests pin:

    - **Idempotent.**  A mean-1 column divided by its mean (1.0) is unchanged,
      so re-entry through ``_join_v_from_sample`` / ``Feature`` is safe.
    - **Ratio-preserving.**  Any weighted mean, share or ratio is invariant:
      scaling every weight in a wave by the same positive constant cancels in
      ``sum(w*x)/sum(w)``.  This is what makes the change safe for analysis.
    - **Scale-destroying, deliberately.**  ``sum(weight)`` is now the wave's
      non-null household count, not a population estimate.

    The cached parquets keep the raw values, so a future ``weights='expansion'``
    kwarg on :meth:`Country.sample` could serve them unchanged.  That kwarg is
    **not** implemented here.

    Skipped without modification: a column with no non-null values at all, and
    any ``(wave, column)`` group whose mean is 0, negative or non-finite (a
    :class:`WeightNormalisationWarning` names it).
    """
    cols = [c for c in _SAMPLE_WEIGHT_COLUMNS if c in df.columns]
    if not cols:
        return df

    # Find the wave axis wherever it is.  Falling back to a whole-frame mean
    # when `t` is merely a COLUMN would pool every wave into one divisor --
    # which is the exact bug this function exists to prevent -- so look in the
    # columns too before giving up.  (`sample` declares `(i, t)` everywhere
    # today; this is a guard against a future shape, not a live case.)
    index_names = list(df.index.names)
    if 't' in index_names:
        groups = df.index.get_level_values('t')
    elif 't' in df.columns:
        groups = df['t']
    else:
        groups = None
    where = country or '?'

    for col in cols:
        # float64 (not the nullable Float64) so pd.NA becomes np.nan and the
        # numpy finiteness test below is well-defined.
        s = pd.to_numeric(df[col], errors='coerce').astype('float64')
        if not s.notna().any():
            continue  # all-null: no mean to divide by, nothing to rescale

        n_neg = int((s < 0).sum())
        if n_neg:
            warnings.warn(
                f"{where}/sample: {n_neg} negative value(s) in `{col}`. "
                f"Sampling weights should be non-negative; normalising anyway "
                f"where the wave mean is positive, but the source is suspect.",
                WeightNormalisationWarning, stacklevel=2)

        if groups is None:
            means = pd.Series(s.mean(), index=s.index, dtype='float64')
        else:
            # `transform('mean')` skips NaN, which IS the required non-null-mean
            # semantics; dropna=False keeps a NaN-`t` group together instead of
            # silently leaving those rows unscaled.
            means = s.groupby(groups, dropna=False,
                              observed=True).transform('mean')

        usable = means.notna() & np.isfinite(means) & (means > 0)
        # A group whose mean is NaN is a wave with NO non-null weights at all
        # (GhanaLSS GLSS1-4).  That is a normal, already-documented data gap,
        # not a defect -- skip it silently, exactly as an all-null column is
        # skipped above.  Only a group that HAS data but whose mean is <= 0 or
        # non-finite is worth a warning: there the division is refused.
        defective = ~usable & means.notna()
        if defective.any():
            bad = sorted({str(w) for w in
                          (groups[defective] if groups is not None
                           else ['<all>'] * int(defective.sum()))})
            warnings.warn(
                f"{where}/sample: `{col}` left un-normalised for "
                f"{int(defective.sum())} row(s) in wave(s) {bad} -- the "
                f"non-null mean is zero, negative or non-finite, so dividing "
                f"would emit inf or flip signs.",
                WeightNormalisationWarning, stacklevel=2)
        if not usable.any():
            continue

        scaled = s / means.where(usable, other=1.0)
        # Preserve a nullable float column as nullable; never cast back to an
        # integer dtype, which would round every rescaled weight to 0 or 1.
        if isinstance(df[col].dtype, pd.Float64Dtype):
            scaled = scaled.astype('Float64')
        df[col] = scaled

    return df


# ---------------------------------------------------------------------------
# GH #323 -- the grain-collapse audit.
#
# THE CLASS OF BUG.  `_normalize_dataframe_index` collapses a non-unique DECLARED
# index.  Where the duplicate rows DISAGREE, the rows it drops are real data
# (distinct people, distinct shocks) and they vanished with no signal.  (It used
# to do so with `groupby(...).first()`; since GH #871 it SELECTS the group's most
# complete observed row -- which changes WHICH row survives, not the fact that
# the others do not.)  #323 was closed once on a warning that could not fire (below); #500,
# #501 and #514 were each closed on a single INSTANCE while the class survived.
#
# WHY THE OLD WARNING COULD NOT FIRE.  It was gated on `not df.index.is_unique`,
# and the L2-country parquet is WRITTEN POST-COLLAPSE -- so on every warm read the
# index is already unique and the gate is False.  The bug hid behind the cache that
# the bug poisoned.  Two fixes follow from that, and both matter:
#   (1) audit BEFORE the collapse, while the evidence still exists;
#   (2) PERSIST the finding into the parquet and re-emit it on the warm read
#       (`local_tools._GRAIN_AUDIT_KEY`), so the signal outlives the destruction.
#
# WHY NOT "just declare an aggregation policy".  Because duplicates on a declared
# index almost never mean "reduce me" -- they mean the IDENTIFIER IS BROKEN or a
# LEVEL IS MISSING.  Mali's `household_roster` declares `(t, i, pid)`, but `pid` is
# a *household* id stamped onto every member (5,149 distinct values across 37,175
# rows), so the collapse keeps ONE PERSON PER HOUSEHOLD and 32,026 people
# disappear.  No reducer is correct there: a selection keeps one person, `sum` is
# meaningless on `Sex`.  Declaring `aggregation: {pid: first}` would only put a signature on the
# corpse.  So the core does NOT aggregate -- consistent with the NO-AGGREGATION-IN-
# CORE contract in SkunkWorks/grain_aggregation_policy.org -- it reports, and (in
# strict mode) refuses.  The one genuine reduction policy we have,
# `_ADDITIVE_MEASURE_COLUMNS` (food_acquired), stays and is lossless.
# ---------------------------------------------------------------------------

class GrainCollapseError(RuntimeError):
    """A declared index was non-unique and collapsing it would destroy rows.

    Raised instead of the default warning when ``LSMS_GRAIN_STRICT`` is set.
    """


class LabelPassThroughWarning(RuntimeWarning):
    """``labels=X`` left some ``j`` values unrenamed (GH #787 finding 2).

    Its own class (rather than a bare ``RuntimeWarning``) so callers and CI
    can target it precisely: ``warnings.simplefilter("error",
    LabelPassThroughWarning)``.  Made fatal by ``LSMS_LABELS_STRICT``
    (:class:`LabelPassThroughError`) -- its own lever, not
    ``LSMS_READ_STRICT`` or ``LSMS_GRAIN_STRICT``: a destroyed row, an empty
    column and a half-relabelled axis are different concerns and must
    ratchet separately.
    """


class LabelPassThroughError(RuntimeError):
    """Raised instead of :class:`LabelPassThroughWarning` under
    ``LSMS_LABELS_STRICT``."""


class LabelAmbiguousWarning(RuntimeWarning):
    """Historical warning from R15 (a) (@ligon 2026-12-11, GH #787 / #926),
    retained for backward API and warning-filter compatibility.

    Superseded on 2026-12-27: :meth:`Country._relabel_j` now raises
    :class:`LabelAmbiguousError` unconditionally whenever a served
    ``Preferred Label`` maps to more than one distinct target in column ``X``
    (carrying the structured report on ``err.report``).  Remains a sibling of
    :class:`LabelPassThroughWarning`, not a subclass.
    """


class LabelAmbiguousError(RuntimeError):
    """Raised by :meth:`Country._relabel_j` when a served ``Preferred Label``
    maps to more than one distinct target in the requested column (GH #787,
    ruling 2026-12-27).

    ``report`` holds the structured conflict dict (``labels``, ``column``,
    ``n_ambiguous``, ``n_values``, ``rows``, ``row_share``,
    ``n_table_ambiguous``, ``ambiguous``).
    """

    def __init__(self, message: str, *, report: dict | None = None):
        super().__init__(message)
        self.report = report


_LABELS_STRICT_ENV = "LSMS_LABELS_STRICT"


def _labels_strict() -> bool:
    """Whether a label pass-through should RAISE rather than warn.

    Same spelling semantics as ``_grain_strict`` / ``_read_strict``
    (``{1, true, yes}``), so knowing one lever is knowing all of them.
    """
    return os.environ.get(_LABELS_STRICT_ENV, "").lower() in {"1", "true", "yes"}


# GH #1964: beside the other label warnings, for callers that filter on it.
from ._relabel_sum import LabelCollisionWarning  # noqa: E402,F401


def _sum_relabel_collisions(before, after, **kwargs):
    """GH #1964: :func:`._relabel_sum.sum_relabel_collisions`.

    Returns *after* unchanged outside ``crop_production`` / ``plot_inputs``.
    Read path: no ``@build_transform`` callable references it."""
    from ._relabel_sum import sum_relabel_collisions
    return sum_relabel_collisions(before, after, **kwargs)


def _j_alias_level(table: str, df: pd.DataFrame) -> str | None:
    """The index level of *df* that ``Index Info: level_aliases`` maps to
    ``j`` for *table* (``crop`` on ``crop_production`` / ``plot_inputs``), or
    ``None``.  GH #1964: ``labels=`` relabels it as it relabels ``j``.

    Runs on every table call, ``labels=`` or not (the default is
    ``'Preferred'``), so it reads the cached
    :func:`_canonical_index_level_aliases`, never ``data_info.yml`` itself."""
    names = list(df.index.names or [])
    for alias, canonical in _canonical_index_level_aliases().get(table, {}).items():
        if canonical == 'j' and alias in names and 'j' not in names:
            return alias
    return None


def _audit_label_pass_through(j_values, rdict: dict, *, country: str,
                              labels: str, column: str,
                              n_examples: int = 10) -> dict | None:
    """Report the ``j`` values *rdict* does not key, or ``None`` if it keys all.

    Pure reporting: never fills, renames or drops.  The report is the dict
    that :meth:`Country._relabel_j` stamps on ``attrs['labels_unmatched']``::

        {'labels': 'Original', 'column': 'Original Label',
         'n_unmatched': 51, 'n_values': 76, 'rows': 106958,
         'row_share': 0.405, 'examples': ['Avocado', 'Beef', ...]}

    NaN ``j`` values are excluded from both numerator and denominator -- a
    null key is Site I's concern (GH #847), not an unlabelled food.
    Deliberately no allowlist and no threshold: one unrenamed food is a
    fact about the served axis, and a known-bad crosswalk stays loud until
    it is fixed.
    """
    values = pd.Index(j_values)
    non_null = values[values.notna()]
    if len(non_null) == 0:
        return None
    keyed = non_null.isin(list(rdict))
    if keyed.all():
        return None
    unmatched = non_null[~keyed]
    distinct = unmatched.unique()
    report = {
        'labels': labels,
        'column': column,
        'n_unmatched': int(len(distinct)),
        'n_values': int(non_null.nunique()),
        'rows': int(len(unmatched)),
        'row_share': float(len(unmatched) / len(non_null)),
        'examples': [str(x) for x in sorted(map(str, distinct))[:n_examples]],
    }
    msg = (
        f"{country}: labels={labels!r} (column {column!r}) leaves "
        f"{report['n_unmatched']} of {report['n_values']} 'j' values "
        f"UNRENAMED, on {report['rows']} rows ({report['row_share']:.1%}): "
        f"the crosswalk does not label them, so they are served beside the "
        f"relabelled ones under their Preferred Label.  Examples: "
        f"{report['examples']}.  Details on result.attrs['labels_unmatched']; "
        f"set {_LABELS_STRICT_ENV}=1 to make this fatal."
    )
    if _labels_strict():
        raise LabelPassThroughError(msg)
    warnings.warn(msg, LabelPassThroughWarning, stacklevel=4)
    return report


def _audit_label_ambiguity(j_values, keys, targets, rdict: dict, *,
                           country: str, labels: str, column: str,
                           n_examples: int = 10) -> None:
    """Refuse with :class:`LabelAmbiguousError` if any served ``j`` has more
    than one distinct target in *column*.

    *keys* / *targets* are the crosswalk's surviving ``(Preferred Label,
    target)`` pairs in table order (blank keys and targets already removed,
    exactly as ``rdict`` was built from them), and *rdict* holds the last-row
    candidate ``rdict[label]`` recorded as ``served`` in the conflict report.

    Returns ``None`` when no SERVED ``j`` is ambiguous (a conflict confined to
    a label the frame does not carry changes nothing served, exactly as a
    fully covered axis emits no pass-through report).  Otherwise raises
    :class:`LabelAmbiguousError` with ``err.report`` set to::

        {'labels': 'Original', 'column': 'Original Label',
         'n_ambiguous': 2, 'n_values': 76, 'rows': 1234, 'row_share': 0.05,
         'n_table_ambiguous': 153,
         'ambiguous': {'Ail': {'served': 'ail',
                               'targets': ['101. Ail', 'Ail', 'ail'],
                               'rows': 1000}, ...}}

    ``n_table_ambiguous`` counts the crosswalk's ambiguous Preferred Labels
    whether served or not (the config census's figure); ``ambiguous`` holds
    every SERVED one, not a sample, keyed and ordered by Preferred Label, its
    ``targets`` in table order.  NaN ``j`` is excluded (Site I, GH #847).  No
    allowlist and no threshold: one ambiguous food is a fact about the
    served axis, as one unrenamed food is.
    """
    seen: dict = {}
    for k, v in zip(keys, targets):
        bucket = seen.setdefault(k, [])
        if v not in bucket:
            bucket.append(v)
    multi = {k: ts for k, ts in seen.items() if len(ts) > 1}
    if not multi:
        return None
    values = pd.Index(j_values)
    non_null = values[values.notna()]
    if len(non_null) == 0:
        return None
    hit = non_null.isin(list(multi))
    if not hit.any():
        return None
    counts = pd.Series(non_null[hit]).value_counts()
    counts = counts[counts > 0]   # a categorical j lists unused categories at 0
    ambiguous = {
        str(k): {'served': str(rdict[k]),
                 'targets': [str(t) for t in multi[k]],
                 'rows': int(counts[k])}
        for k in sorted(counts.index, key=str)
    }
    n_rows = int(hit.sum())
    report = {
        'labels': labels,
        'column': column,
        'n_ambiguous': int(len(ambiguous)),
        'n_values': int(non_null.nunique()),
        'rows': n_rows,
        'row_share': float(n_rows / len(non_null)),
        'n_table_ambiguous': int(len(multi)),
        'ambiguous': ambiguous,
    }
    examples = [f"{k!r} -> {r['served']!r} (of {r['targets']!r})"
                for k, r in list(ambiguous.items())[:n_examples]]
    msg = (
        f"{country}: labels={labels!r} (column {column!r}) cannot unambiguously "
        f"rename {report['n_ambiguous']} of {report['n_values']} served 'j' "
        f"values whose Preferred Label has MORE THAN ONE target in the "
        f"crosswalk, on {report['rows']} rows ({report['row_share']:.1%}; "
        f"{report['n_table_ambiguous']} such "
        f"label{'' if report['n_table_ambiguous'] == 1 else 's'} in "
        f"the table).  Examples: {examples}.  Scalar labels= requires a "
        f"well-defined mapping from Preferred Label; read raw codes/spellings "
        f"from Country.categorical_mapping or source data instead."
    )
    raise LabelAmbiguousError(msg, report=report)


def merge_label_ambiguity_reports(sources) -> dict:
    """Union the per-country ``labels_ambiguous`` reports for ``Feature()``.

    The twin of :func:`merge_label_pass_through_reports`: the Country-level
    report is flat, ``Feature`` keys it by country at capture, and the result
    is ``{country: report}`` for every kept country that served an ambiguous
    ``j`` (GH #787 item 1).
    """
    merged: dict = {}
    for src in sources:
        attrs = getattr(src, 'attrs', src) or {}
        per_country = attrs.get('labels_ambiguous')
        if isinstance(per_country, Mapping):
            merged.update(per_country)
    return merged


def merge_label_pass_through_reports(sources) -> dict:
    """Union the per-country ``labels_unmatched`` reports for ``Feature()``.

    The Country-level report (:func:`_audit_label_pass_through`) is FLAT --
    one country, one dict -- so ``Feature`` keys it by country at capture
    time and hands this function ``[{'labels_unmatched': {country: report}},
    ...]`` (bare ``attrs`` mappings or frames carrying them).  The result is
    ``{country: report}`` for every kept country that passed ``j`` values
    through unrenamed; a country with nothing unmatched contributes nothing,
    so an all-matched assembly carries no key at all (GH #787, item 3).
    """
    merged: dict = {}
    for src in sources:
        attrs = getattr(src, 'attrs', src) or {}
        per_country = attrs.get('labels_unmatched')
        if isinstance(per_country, Mapping):
            merged.update(per_country)
    return merged


_TANZANIA_RESIDENCE_MARKETS = ('ResidenceRegion', 'ResidenceDistrict')

#: ``cluster_features`` columns that became ``District`` (GH #2842, ruling
#: 2026-12-31).  ``market=`` still accepts the old name, for its own country
#: only: elsewhere the name was never a column and still raises ``KeyError``.
_RENAMED_MARKETS = {
    ('Azerbaijan', 'Rayon'): 'District',
    ('EthiopiaRHS', 'Woreda'): 'District',
    ('Liberia', 'County'): 'District',
}
#: The old names last one minor release: they ship deprecated in 0.22 (0.21.0 is
#: the latest release) and go in this one.  tests/test_gh2842_district.py fails then.
_RENAMED_MARKETS_REMOVED_IN = '0.23.0'


def _warn_caller(message: str, category: type[Warning]) -> None:
    """Warn at the first frame outside lsms_library: the user's Country or
    Feature call, not the generated method."""
    level, frame = 1, sys._getframe(0)
    pkg = os.path.dirname(os.path.abspath(__file__)) + os.sep
    while frame is not None and frame.f_code.co_filename.startswith(pkg):
        frame, level = frame.f_back, level + 1
    warnings.warn(message, category, stacklevel=level)


def _current_market_name(country: Country, column: str) -> str:
    """*column*, or the name that replaced it (with a ``DeprecationWarning``)."""
    new = _RENAMED_MARKETS.get((getattr(country, 'name', None), column))
    if new is None:
        return column
    _warn_caller(
        f"{country.name}: market={column!r} is deprecated and will be removed in "
        f"{_RENAMED_MARKETS_REMOVED_IN}. {column} is now cluster_features.{new}. "
        f"Use market={new!r}.", DeprecationWarning)
    return new


def _tanzania_residence_market(country: Country, flat: pd.DataFrame, column: str,
                               table: str | None) -> pd.Series:
    """One label per Tanzania interview, repeated in input order (ledger #2591 §5).

    Read only the rounds present. A table supplying its own labels or cluster
    keys is already finalized, so use that copy instead of reading it again.
    """
    first = '2008-09'
    pair = column == 'ResidenceDistrict'
    result = pd.Series(pd.NA, index=flat.index, dtype=object)

    def assign(rows, places, prefix=''):
        if not places.index.is_unique:
            raise pd.errors.MergeError(
                f"Tanzania: market={column!r} needs one row per (i, t) in "
                f"{'household_residence' if prefix else 'sample'}.")

        def name(field):
            text = places[prefix + field].astype('string').str.strip()
            return text.mask(text.eq(''))

        labels = name('Region')
        if pair:
            # The same district name can occur in two regions within a wave.
            # Nullable strings keep the whole pair missing if either is blank.
            labels = labels + ' / ' + name('District')
        keys = pd.MultiIndex.from_frame(flat.loc[rows, ['i', 't']])
        result.loc[rows] = labels.reorder_levels(['i', 't']).reindex(keys).array

    valid = flat['i'].notna() & flat['t'].notna()
    baseline = valid & flat['t'].eq(first)
    if baseline.any():
        sample = (flat.loc[baseline].set_index(['i', 't']) if table == 'sample'
                  else country.sample(waves=[first]))
        fields = ['Region', 'District'] if pair else ['Region']
        clusters = country.cluster_features(waves=[first])[fields]
        clusters = clusters.loc[clusters.index.get_level_values('v').notna()]
        places = sample[['v']].join(clusters, on=['t', 'v'], validate='many_to_one')
        assign(baseline, places)

    later = valid & flat['t'].ne(first)
    if later.any():
        if table == 'household_residence':
            places = flat.loc[later].set_index(['i', 't'])
        else:
            waves = flat.loc[later, 't'].unique().tolist()
            places = country.household_residence(waves=waves)
        assign(later, places, 'Residence')
    return result


class MarketFallbackWarning(UserWarning):
    """A market-keyed result uses the survey-country name as its market."""


_MARKET_FALLBACK_DEFERRED = ContextVar("lsms_market_fallback_deferred", default=False)


@contextmanager
def _defer_market_fallback_warning():
    """Let Feature report its retained fallback countries together."""
    token = _MARKET_FALLBACK_DEFERRED.set(True)
    try:
        yield
    finally:
        _MARKET_FALLBACK_DEFERRED.reset(token)


class SampleUnavailableWarning(UserWarning):
    """``sample`` could not be read, so a table is served without what it supplies.

    ``v`` (``Country._join_v_from_sample``) or the household-level market label
    (``Country._add_market_index``).  Only for a source that is not there or a ``sample``
    with no ``v``; a refusal from ``sample`` raises instead (GH #1546).
    """


class LegacyFallbackWarning(UserWarning):
    """A derived table's derivation failed and the country's legacy build answered instead.

    Only where a legacy route exists (``Country._legacy_can_build``); anywhere else the
    failure itself is raised.  This used to be an INFO log line (GH #1516).
    """


class CacheRebuildWarning(UserWarning):
    """A table is being rebuilt from source for a reason the user did not ask for (GH #920(a)).

    Emitted by :meth:`Country._report_rebuild` on BOTH install shapes (git
    checkout and pip), once per rebuild descent:

    - a miss that is expected stays quiet: ``no parquet`` (a first build, or
      after ``cache clear``) and ``LSMS_NO_CACHE`` (the user asked);
    - ``STALE`` (hash differs, or a hashless parquet, GH #809), ``coverage``
      and ``read-error`` warn, naming the reason;
    - a **repeat** warns whatever the reason: the same ``(country, table)``
      rebuilt again at the same managed destination in this process without
      its wave coverage growing (or the same exact auxiliary Date subset
      did not complete and missed again),
      so the previous
      rebuild's parquet was not written or is not being read back --
      the "re-aggregates on every call" symptom #920 was filed for.  A
      rebuild after the table's INPUTS changed (a config edit mid-session:
      the expected hash moved) is not a repeat; it is graded by its reason.

    ``reason`` is the gate's miss reason (``'repeat: ...'`` for a repeat);
    ``country``, ``table`` and ``waves`` say what is rebuilt.  Filter it by
    class: ``warnings.filterwarnings('ignore', category=CacheRebuildWarning)``.
    (@ligon, 2026-10-18.)
    """

    def __init__(self, message: str, *, country: str, table: str,
                 reason: str, waves: tuple = ()):
        super().__init__(message)
        self.country = country
        self.table = table
        self.reason = reason
        self.waves = waves


@dataclass
class _RebuildAttempt:
    expected: str | None
    waves: frozenset[str]
    completed: bool = False  # set only by a successful exact auxiliary Date lookup


# (country, table, managed destination, exact auxiliary Date subset or None).
# Process-local: a fresh process reading a previous parquet is the cache working.
_REBUILD_HISTORY: dict[tuple[str, str, Path, frozenset[str] | None], _RebuildAttempt] = {}

# Miss reasons that are expected and stay quiet (prefix match).
_QUIET_REBUILD_REASONS = ("no parquet", "LSMS_NO_CACHE")


class GrainCollapseWarning(RuntimeWarning):
    """A declared index was non-unique; collapsing it destroyed rows (GH #323).

    Its own class (rather than a bare ``RuntimeWarning``) so callers and CI can
    target it precisely: ``warnings.simplefilter("error", GrainCollapseWarning)``.
    """


def _no_cache() -> bool:
    """Whether ``LSMS_NO_CACHE`` is on: ``1``, ``true`` or ``yes``, in any case.

    Both L2 read gates (GH #1455) and the YAML-path L2-wave write gate
    (GH #1501) use this predicate, spelled as :func:`_grain_strict` spells its
    lever.  ``0``, ``false``, ``no``, an empty string and anything else leave it
    off.  Route every new read through this.
    """
    return os.environ.get("LSMS_NO_CACHE", "").lower() in {"1", "true", "yes"}


def _grain_strict() -> bool:
    """Whether a destructive grain collapse should RAISE rather than warn.

    Default is warn: making it fatal out of the box breaks ~30 countries at once
    and gets reverted, and a revert is how the class survives.  Strict mode is
    what lets tests and CI ratchet the census down to zero without a
    known-bad allowlist (an allowlist is the same disease with a registry).
    """
    return os.environ.get("LSMS_GRAIN_STRICT", "").lower() in {"1", "true", "yes"}


def _audit_index_collapse(
    df: pd.DataFrame, levels: list[str],
) -> dict[str, Any] | None:
    """Measure what collapsing *df* onto *levels* would destroy.

    Returns ``None`` when the collapse is provably lossless, else a report dict.

    THE DISTINCTION THAT MAKES THIS SIGNAL READABLE.  Across the 40 countries,
    ~7.5M rows sit on a duplicated declared index -- but 6.46M of them are EXACT
    duplicates of a row that survives (a cluster attribute repeated once per
    household in the cluster, say).  Collapsing those loses nothing.  Only ~542k
    rows sit in groups whose rows actually DISAGREE, and those are the real data
    loss.  Warning on the raw duplicate count would bury the 542k under 6.5M false
    alarms -- and a warning nobody reads is exactly how this bug survived.  So:

    - a duplicate group whose rows are all mutually identical -> lossless dedup,
      not reported;
    - a group containing any two rows that differ -> DESTRUCTIVE; every row it
      drops is counted, including a row that happens to duplicate another inside
      that group (two identical roster rows are still two distinct PEOPLE, and a
      household's size is wrong if you drop one).

    Missing values count as values: two rows that differ only in *whether* a field
    is recorded are different rows.  That is deliberately conservative -- it
    over-reports rather than under-reports, and it is what caught
    ``Burkina_Faso/shocks``, where ``first()`` used to keep an all-``<NA>`` row
    and throw away the row with the real answers.  (Since GH #871 the collapse
    serves the MOST COMPLETE row, so that particular row is now the one that
    survives -- the audit is unchanged and still reports the group, because the
    other rows are still gone.  The audit reports LOSS; which row is served is a
    separate question, and the two ratchet separately.)

    ``nan_key_rows`` is a SEPARATE loss riding along in the same operation:
    ``groupby()`` defaults to ``dropna=True``, so a row with NaN in a declared
    index level is DELETED OUTRIGHT by the collapse, not merely merged into it.
    """
    if not levels:
        return None
    try:
        n_nan_key_rows = int(df.index.to_frame().isna().any(axis=1).sum())
    except (TypeError, ValueError):
        n_nan_key_rows = 0

    # If the audit itself cannot run we must NOT return None -- None means
    # "provably lossless", and an instrument that fails silently and reports
    # clean is the exact disease this whole change exists to cure.  Say so
    # instead, loudly, and let the caller decide (strict mode makes it fatal).
    #
    # Cost note: the stringify below is O(rows) and is the expensive part
    # (~3 s on the largest cell, Mali/cluster_features/2021-22 at 4.7M rows).
    # It runs ONLY when the index is already known to be non-unique, and ONLY on
    # the cold build path -- a warm read pays ~1 ms to read the stamp instead.
    try:
        # Stringify to make every column hashable (categoricals, lists, pd.NA)
        # and to make NA compare equal to NA rather than to nothing.
        flat = df.reset_index().astype(str)
        size = flat.groupby(levels, dropna=False, observed=True).size()
        distinct = (flat.drop_duplicates()
                        .groupby(levels, dropna=False, observed=True).size())
    except (TypeError, ValueError, KeyError) as exc:
        return {
            "levels": list(levels),
            "rows": int(len(df)),
            "dropped": int(df.index.duplicated().sum()),
            "destroyed": 0,
            "conflicting_groups": 0,
            "nan_key_rows": n_nan_key_rows,
            "unauditable": f"{type(exc).__name__}: {exc}",
        }

    n_dropped = int(size.sum() - len(size))
    conflicting = distinct.index[distinct > 1]
    n_destroyed = int((size.loc[conflicting] - 1).sum()) if len(conflicting) else 0

    if not n_destroyed and not n_nan_key_rows:
        return None  # provably lossless: nothing to report
    return {
        "levels": list(levels),
        "rows": int(len(df)),
        "dropped": n_dropped,
        "destroyed": n_destroyed,
        "conflicting_groups": int(len(conflicting)),
        "nan_key_rows": n_nan_key_rows,
    }


def _format_grain_report(report: dict[str, Any]) -> str:
    country = report.get("country") or "?"
    table = report.get("table") or "?"
    wave = report.get("wave")
    where = f"{country}/{table}" + (f"/{wave}" if wave else "")
    levels = ", ".join(report.get("levels") or [])
    site = report.get("site")
    if report.get("kind") == "cells_blanked":
        # GH #868: the EXPLICIT reducer (build_transforms.reduce_to_agreed,
        # on_conflict='na').  Not a row loss -- no row is dropped -- so none
        # of the sentences below fit, and in particular not "do NOT declare a
        # reducer": this report was filed BY the sanctioned reducer, invoked
        # in writing at the call site.  It withheld a value the sources
        # contradict; say that, and name the groups and columns.
        cols = report.get("columns") or {}
        per_col = ", ".join(f"{c}: {n:,}" for c, n in cols.items()) or "?"
        examples = ", ".join(report.get("examples") or []) or "?"
        return (
            f"{where}: reduce_to_agreed(on_conflict='na') on ({levels}) found "
            f"{report.get('conflicting_groups', 0):,} of {report.get('groups', 0):,} "
            f"index group(s) whose rows DISAGREE, and BLANKED "
            f"{report.get('cells_blanked', 0):,} cell(s) rather than pick a winner "
            f"(conflicted groups per column: {per_col}; e.g. {examples}). "
            f"No row was dropped: the group is served with the withheld value "
            f"missing. Such a group is a pre-existing defect in the source "
            f"(a broken identifier or a missing index level), made visible by "
            f"the reducer -- fix it there. "
            f"Set LSMS_GRAIN_STRICT=1 to make this fatal. GH #868 / #323."
        )
    duplicated = bool(report.get("dropped") or report.get("destroyed")
                      or report.get("unauditable"))
    # GH #323 Site 2: the household -> cluster projection.  Not a *declared*-index
    # collapse -- the index is deliberately narrowed from (t, v, i) to (t, v) -- so
    # say what actually happened rather than borrowing Site 1's sentence.
    if site == 'Wave.cluster_features':
        bits = [
            f"{where}: cluster_features was projected from HOUSEHOLD grain onto the "
            f"cluster grain ({levels}), and the households in a cluster DISAGREE."
        ]
    elif duplicated:
        bits = [f"{where}: declared index ({levels}) is NOT UNIQUE."]
    else:
        # missing-level-only report: the index is unique, but only because it was
        # silently narrowed.
        bits = [f"{where}: declared index was SILENTLY NARROWED to ({levels})."]
    if report.get("unauditable"):
        bits.append(
            f"The collapse COULD NOT BE AUDITED ({report['unauditable']}), so it is "
            f"NOT known to be safe: {report.get('dropped', 0):,} row(s) were dropped "
            f"by the collapse and may carry data. Treat as data loss until shown "
            f"otherwise."
        )
    if report.get("destroyed"):
        bits.append(
            f"Collapsing it DESTROYED {report['destroyed']:,} "
            f"of {report['rows']:,} rows whose values DISAGREE "
            f"({report['conflicting_groups']:,} conflicting index tuples). "
            f"These rows are gone from the returned data."
        )
    if report.get("missing_levels"):
        bits.append(
            f"Declared index level(s) {report['missing_levels']} are ABSENT from the "
            f"data, so the index was silently narrowed -- that is very likely what "
            f"manufactured these duplicates."
        )
    if report.get("nan_key_rows"):
        bits.append(
            f"Additionally {report['nan_key_rows']:,} row(s) carry NaN in a declared "
            f"index level and are DELETED OUTRIGHT by the collapse (groupby dropna)."
        )
    if site == 'Wave.cluster_features':
        bits.append(
            "cluster_features is collapsed by SELECTING one household's row -- the "
            "most complete one (GH #871; it used to be a per-column "
            "groupby().first() COMPOSITE that existed in no household). The row "
            "served is an observed one, but the other households' rows are gone. "
            "The comment that used to "
            "license this ('Region/Rural/District are invariant within a cluster by "
            "construction of the LSMS-ISA sampling design') is false here: this "
            "cluster id is NOT unique at the grain it is being used at. Fix the "
            "cluster key (e.g. make v a composite of district+cluster code), do not "
            "declare a reducer: the core does not aggregate "
            "(SkunkWorks/grain_aggregation_policy.org). "
            "Set LSMS_GRAIN_STRICT=1 to make this fatal. GH #323 (Site 2), GH #161."
        )
    else:
        bits.append(
            "Duplicates on a declared index almost always mean the IDENTIFIER IS BROKEN "
            "or an index LEVEL IS MISSING -- fix the index (source a real id, or declare "
            "the level the survey actually varies over). Do NOT declare a reducer: the "
            "core does not aggregate (SkunkWorks/grain_aggregation_policy.org). "
            "Set LSMS_GRAIN_STRICT=1 to make this fatal. GH #323."
        )
    return " ".join(bits)


# Reports produced during a build, keyed by (country, table).  The collapse
# happens deep in a per-wave call but must be stamped into the L2-country parquet
# written much later by a different function, and pandas drops ``df.attrs`` across
# merge/set_index/groupby (see CLAUDE.md) -- so routing the report through attrs
# would silently lose it, which is the very failure mode being fixed here.
_GRAIN_LEDGER: dict[tuple[str, str], list[dict[str, Any]]] = {}


def _file_grain_report(report: dict[str, Any]) -> None:
    """File a grain report for the cache writer WITHOUT emitting it.

    The ledger-only half of :func:`_record_grain_report`, for a site that
    emits its own signal (``build_transforms.reduce_to_agreed`` warns with its
    own ``GrainConflictWarning`` class, pinned by tests) but still needs the
    report stamped into the parquet and replayed warm (GH #868).  Same
    append-unless-identical rule as the parallel-wave relay.
    """
    key = (report.get("country") or "?", report.get("table") or "?")
    existing = _GRAIN_LEDGER.setdefault(key, [])
    if report not in existing:
        existing.append(report)


def _record_grain_report(report: dict[str, Any]) -> None:
    """Emit a grain-collapse report and file it for the cache writer."""
    _file_grain_report(report)
    _emit_grain_report(report)


def _emit_grain_report(report: dict[str, Any]) -> None:
    """Raise (strict) or warn (default).  The single choke point for the signal."""
    msg = _format_grain_report(report)
    if _grain_strict():
        raise GrainCollapseError(msg)
    warnings.warn(msg, GrainCollapseWarning, stacklevel=2)


def grain_reports(country: str | None = None, table: str | None = None) -> list[dict]:
    """Grain-collapse reports filed during this process (GH #323).

    Public read-only accessor, for tests / the audit harness / a user who wants to
    assert their analysis lost nothing.
    """
    out: list[dict[str, Any]] = []
    for (c, t), reports in _GRAIN_LEDGER.items():
        if country is not None and c != country:
            continue
        if table is not None and t != table:
            continue
        out.extend(reports)
    return out


def _replay_grain_audit(reports: Any, country: str, table: str,
                        wave: str | None = None) -> None:
    """Re-emit reports stamped into an L2 parquet by the cold build (GH #323).

    THIS IS THE LINE THAT MAKES THE FIX REAL.  Without it every warning is a
    cold-build-only event, and since practically all reads are warm, the loss goes
    back to being invisible the moment the cache is populated -- which is precisely
    how #323 survived its first fix.

    ``wave`` (GH #868) is the wave a WAVE-level parquet was read for; it fills a
    report that carries no ``wave`` of its own and never overrides one.  Under
    the framework's ``build_context`` a stamped report's ``wave`` is the wave
    FOLDER (``Wave.year``), so a two-round folder (Nigeria PP/PH) must pass
    ``wave=`` explicitly to the reducer to name the round -- only a report
    filed that way arrives here already naming it. ``wave_folder`` keeps the
    framework folder identity separate when selecting that wave stamp.
    Replaying a wave stamp
    files it under ``(country, table)``, so
    the L2-country write that follows carries it forward: that is how a wave
    script's stamp reaches the country parquet without a second mechanism.
    """
    if not isinstance(reports, list):
        return
    for report in reports:
        if not isinstance(report, dict):
            continue
        report = {**report, "country": country, "table": table, "from_cache": True}
        if wave is not None and report.get("wave") is None:
            report["wave"] = wave
        # _record_ (not just _emit_): grain_reports() must be a reliable account of
        # what a session lost, whether the loss happened during THIS process's cold
        # build or during some earlier one whose parquet we are now serving.
        _record_grain_report(report)


def _tanzania_private_make_flag(country_path: Path, flag: str) -> bool:
    """Look for a command-line-only selector in the active default Makefile."""
    make_dir = country_path / '_'
    try:
        for name in ('GNUmakefile', 'makefile'):
            try:
                (make_dir / name).lstat()
            except FileNotFoundError:
                continue
            return False  # GNU Make would not run the reviewed default file.
        makefile = (make_dir / 'Makefile').read_text(encoding='utf-8')
    except (OSError, UnicodeError):
        return False
    return f'ifeq ($(origin {flag}):$({flag}),command line:1)' in makefile.splitlines()


def _tanzania_private_crop_make(country_path: Path) -> bool:
    """Only the reviewed Makefile opts into prepared Tanzania crop inputs."""
    return _tanzania_private_make_flag(country_path, 'LSMS_TANZANIA_CROP_MONTH_PRIVATE_MAKE')


def _tanzania_prepared_inputs(country_path, root, prepared, ownership, known, flag) -> bool:
    """Allow a private recipe only for the exact reviewed Wave inputs."""
    return (ownership == known and len(prepared) == len(known)
            and set(prepared) == {root / path for path in known}
            and not any(os.getenv(key) for key in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS'))
            and _tanzania_private_make_flag(country_path, flag))


def _tanzania_private_livestock_make(country_path, root, prepared, ownership) -> bool:
    """The #1288 Country recipe may consume these two prepared script leaves."""
    known = {Path('Tanzania') / folder / '_' / 'livestock.parquet': ([folder], False)
             for folder in ('2019-20', '2020-21')}
    return _tanzania_prepared_inputs(country_path, root, prepared, ownership, known,
                                     'LSMS_TANZANIA_LIVESTOCK_PRIVATE_MAKE')


def _tanzania_private_shocks_make(country_path, root, prepared, ownership) -> bool:
    """Keep the shared UPD script and both modern YAML owners intact (GH #1957)."""
    known = {
        Path('Tanzania/2008-15/_/shocks.parquet'): (
            ['2008-09', '2010-11', '2012-13', '2014-15'], False),
        Path('Tanzania/2019-20/_/shocks.parquet'): (['2019-20'], True),
        Path('Tanzania/2020-21/_/shocks.parquet'): (['2020-21'], True),
    }
    return _tanzania_prepared_inputs(country_path, root, prepared, ownership, known,
                                     'LSMS_TANZANIA_SHOCKS_PRIVATE_MAKE')


def _tanzania_prepared_crop_month_reports(root, prepared, ownership):
    return _prepared_crop_month_reports(root, prepared, ownership, "Tanzania")


def _niger_prepared_crop_month_reports(root, prepared, ownership):
    return _prepared_crop_month_reports(root, prepared, ownership, "Niger")


_MALI_CROP_MAKE_WAVES = ("2014-15", "2017-18", "2018-19", "2021-22")
_MALI_CROP_MAKE_DIGEST = "a5b786e2cc5c5dc52f36c440196c7d07d3dc471585b41066cce389b674c4cd26"
_MALI_CROP_MAKE_SCRIPT_DIGESTS = {
    "2014-15": "05f1bf27f365959db89c0b6988196a36c36166fe0db9d9ba3ebb69b2067ee922",
    "2017-18": "cc4e48d6f0bdabb3cc4aff9749ba57cc08c8991b52168d3dc96a678b8d7722ba",
    "2018-19": "985e5902c5f48a64127c323b99e63e514ddb12609ffe5687c53dae4431d558f1",
    "2021-22": "16eab989a7201fa053cc742ad5a8af609c1bbd84b419a0888a60c8372c74770a",
    "": "52b56a1b86d5c8f31db135fc812a5063679818ad72fa20bd9b70b194a4b68d5f",
}


def _mali_crop_month_make_ownership(country):
    """Only the reviewed four script leaves and compiler may issue proof."""
    if (any(os.getenv(key) for key in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS'))
            or _wave_leaf_make_digest(country.file_path / '_' / 'Makefile') != _MALI_CROP_MAKE_DIGEST):
        return None
    known = {Path('Mali') / wave / '_' / 'crop_production.parquet': ([wave], False)
             for wave in _MALI_CROP_MAKE_WAVES}
    if country._make_wave_inputs('crop_production') != known:
        return None
    for wave, digest in _MALI_CROP_MAKE_SCRIPT_DIGESTS.items():
        script = country.file_path / wave / '_' / 'crop_production.py'
        if (script.is_symlink() or cached_file_hash(script) != digest
                or (wave and any(os.path.lexists(script.with_name(name))
                                 for name in ('Makefile', 'GNUmakefile', 'makefile')))):
            return None
    env = _script_subprocess_env()
    make = shutil.which('make', path=env.get('PATH'))
    python = shutil.which('python', path=env.get('PATH'))
    if not make or not python or Path(python).resolve() != Path(sys.executable).resolve():
        return None
    try:
        version = subprocess.run([make, '--version'], env=env, capture_output=True, timeout=5)
    except (OSError, subprocess.SubprocessError):
        return None
    return known if version.returncode == 0 and version.stdout.startswith(b'GNU Make ') else None


def _mali_crop_month_make_stamp(dates):
    """Bind the prepared-route marker to the reports written on that snapshot."""
    payload = json.dumps(dates, sort_keys=True, separators=(',', ':')).encode()
    return hashlib.sha256(payload).hexdigest().encode('ascii')


def _mali_prepared_crop_month_reports(root, prepared, ownership, selected):
    """Keep only complete original physical-owner report pairs."""
    country, table = 'Mali', 'crop_production'
    if (len(prepared) != len(ownership) or set(prepared) != {root / rel for rel in ownership}
            or any(not path.is_file() or path.is_symlink()
                   or path.resolve() != root.resolve() / path.relative_to(root)
                   for path in prepared)):
        raise DatetimeParseError("Mali/crop_production: incomplete prepared Wave ownership.")
    reports = []
    for path in prepared:
        folder = path.relative_to(root).parts[1]
        columns = _datetime_parse._date_receipt_columns(country, table, folder)
        if not columns:
            continue  # neither EHCVM folder has an owned seasonal month
        with path.open('rb') as stream:
            stamp = _CountryCacheFooter(stream)._country_datetime_stamp()
        exact = (isinstance(stamp, list) and len(stamp) == len(columns)
                 and all(isinstance(r, dict) and r.get('country') == country
                         and r.get('table') == table and r.get('wave_folder') == folder
                         and r.get('wave') == folder and r.get('column') in columns
                         and not r.get('from_cache') for r in stamp))
        try:
            _require_crop_month_reports(stamp if exact else None, {folder: folder}, country)
        except DatetimeParseError:
            if folder in selected:
                raise
            # Missing or ambiguous unselected proof cannot prove a later request.
            continue
        reports.extend(stamp)
    return reports




_ETHIOPIA_CROP_MAKE_WAVES = ('2011-12', '2013-14', '2015-16', '2018-19', '2021-22')
_ETHIOPIA_CROP_MAKE_DIGEST = "3684c041e057c449cd84dd05628c959e2c446df7a2404d824efcfb3f7065f858"
_ETHIOPIA_CROP_MAKE_SCRIPT_DIGESTS = {
    "2011-12": "6ad4af08b0ebd6d95bfc3d1314af3aa37f546cf2f37d60fcd34823930b0903c9",
    "2013-14": "4f902a8cd3a9ca17fb4d7eb895c7cd903badef68cc9c5568229ce24d46cf665d",
    "2015-16": "f35db739136777fce4457a76fe34c890f17ea59f231d4378f3ad1571ea580391",
    "2018-19": "4721fea452001e29e81c4866501a0f49b1b6b0a99944df5322cf6e274c8254ee",
    "2021-22": "c8a434203ca4017f192fcce48fadc95442e008be758c761e7456c949949aa58b",
    "": "01366e66c3d9d4ad8456849876dcd8be616fa46c19664eb37f2e0538bc7c9da4",
}


def _ethiopia_crop_month_make_ownership(country):
    """Only the reviewed five relative script targets may issue proof."""
    if (any(os.getenv(key) for key in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS'))
            or _wave_leaf_make_digest(country.file_path / '_' / 'Makefile')
            != _ETHIOPIA_CROP_MAKE_DIGEST):
        return None
    known = {Path('Ethiopia') / wave / '_' / 'crop_production.parquet': ([wave], False)
             for wave in _ETHIOPIA_CROP_MAKE_WAVES}
    if country._make_wave_inputs('crop_production') != known:
        return None
    for wave, digest in _ETHIOPIA_CROP_MAKE_SCRIPT_DIGESTS.items():
        script = country.file_path / wave / '_' / 'crop_production.py'
        if (script.is_symlink() or cached_file_hash(script) != digest
                or (wave and any(os.path.lexists(script.with_name(name)) for name in (
                    'Makefile', 'GNUmakefile', 'makefile',
                    'crop_production.parquet', 'crop_production.parquet.dvc')))):
            return None
    env = _script_subprocess_env()
    make = shutil.which('make', path=env.get('PATH'))
    python = shutil.which('python', path=env.get('PATH'))
    if not make or not python or Path(python).resolve() != Path(sys.executable).resolve():
        return None
    try:
        version = subprocess.run([make, '--version'], env=env, capture_output=True, timeout=5)
    except (OSError, subprocess.SubprocessError):
        return None
    return known if version.returncode == 0 and version.stdout.startswith(b'GNU Make ') else None


def _ethiopia_crop_month_make_stamp(dates):
    """Bind the private prepared-route marker to these five Wave reports."""
    payload = json.dumps(dates, sort_keys=True, separators=(',', ':')).encode()
    return hashlib.sha256(b"ethiopia-prepared-crop-months-v1\0" + payload).hexdigest().encode('ascii')


def _ethiopia_prepared_crop_month_reports(root, prepared, ownership, selected):
    """Accept only the original physical footer, never the compiler's replay."""
    country, table = 'Ethiopia', 'crop_production'
    if (len(prepared) != len(ownership) or set(prepared) != {root / rel for rel in ownership}
            or any(not path.is_file() or path.is_symlink()
                   or path.resolve() != root.resolve() / path.relative_to(root)
                   for path in prepared)):
        raise DatetimeParseError("Ethiopia/crop_production: incomplete prepared Wave ownership.")
    dates = []
    for path in prepared:
        folder = path.relative_to(root).parts[1]
        columns = _datetime_parse._date_receipt_columns(country, table, folder)
        with path.open('rb') as stream:
            stamp = _CountryCacheFooter(stream)._country_datetime_stamp()
        # Validate original identity, before generic replay normalizes it.
        exact = (columns and isinstance(stamp, list) and len(stamp) == len(columns)
                 and all(isinstance(r, dict) and r.get('country') == country
                         and r.get('table') == table and r.get('wave_folder') == folder
                         and r.get('wave') == folder and r.get('column') in columns
                         and not r.get('from_cache') for r in stamp))
        if not columns:
            raise DatetimeParseError(
                f"{country}/{table}/{folder}: undeclared prepared Wave receipt columns.")
        try:
            _require_crop_month_reports(stamp if exact else None, {folder: folder}, country)
        except DatetimeParseError:
            if folder in selected:
                raise
            # Structural absence cannot prove a later request. Structurally
            # valid reports of bad values below must survive for later replay.
            continue
        dates.extend(stamp)
    return dates


def _prepared_crop_month_reports(root, prepared, ownership, country):
    """Use only receipts on the prepared Wave owning the named operand."""
    dates = []
    seen = set()
    for path in prepared:
        relative = path.relative_to(root)
        logical, _ = ownership[relative]
        folder = relative.parts[1]
        visits = set(map(str, logical))
        seen.add(relative)
        if country == 'Niger' and folder != '2014-15':
            continue  # unowned crop Waves cannot supply MONTH evidence
        stamp = [r for r in read_parquet_datetime_audit(path) or ()
                 if isinstance(r, dict) and r.get('country') == country
                 and r.get('table') == 'crop_production'
                 and r.get('wave_folder') == folder and str(r.get('wave')) in visits]
        _require_crop_month_reports(stamp, dict.fromkeys(visits, folder), country)
        dates.extend(stamp)
    if seen != set(ownership):
        raise _datetime_parse.DatetimeParseError(
            f'{country}/crop_production: prepared Wave month evidence is incomplete.')
    return dates


_NIGERIA_W5_DATE_PATH = Path('Nigeria/2023-24/_/interview_date.parquet')
_NIGERIA_W5_DATE_VISITS = frozenset(('2023Q3', '2024Q1'))
_NIGERIA_W5_DATE_COLUMNS = ('int_t', 'InterviewResult')


def _nigeria_w5_date_shape_owner(country, ownership):
    """The reviewed W5 leaf and the exact compiler that consumes its bytes."""
    if (country.name != 'Nigeria'
            or ownership.get(_NIGERIA_W5_DATE_PATH) != (['2023Q3', '2024Q1'], False)
            or any(os.getenv(key) for key in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS'))):
        return False
    country_dir = country.file_path / '_'
    wave_dir = country.file_path / '2023-24' / '_'
    if (any(os.path.lexists(wave_dir / name) for name in ('Makefile', 'GNUmakefile', 'makefile'))
            or _wave_leaf_make_digest(country_dir / 'Makefile')
                != '3391d1e4dc6dc5116bfc364b3bac2f777ba483098860ec9be4e3366625a39b49'):
        return False
    for script, expected in (
        (wave_dir / 'interview_date.py',
         'c196e398cc383df4efb8fcd311771e3125db81c0a6bd08f2dc7dd6af17cb9aed'),
        (country_dir / 'interview_date.py',
         '7ffb162314163811ac8d2a47f311c1bd50a42d9680868561477fb4a29b9fb817'),
    ):
        if script.is_symlink() or cached_file_hash(script) != expected:
            return False
    python = shutil.which('python', path=_script_subprocess_env().get('PATH'))
    return python is not None and Path(python).resolve() == Path(sys.executable).resolve()


def _nigeria_w5_date_shape_stamp(generation):
    """Versioned ownership of the two observed W5 logical column lists."""
    return json.dumps([generation, str(_NIGERIA_W5_DATE_PATH),
                       {visit: _NIGERIA_W5_DATE_COLUMNS
                        for visit in sorted(_NIGERIA_W5_DATE_VISITS)}],
                      separators=(',', ':')).encode('ascii')


def _nigeria_w5_select_date_columns(frame, waves):
    """Project only the owned W5 subset, before the stock Date finalizer."""
    requested = set(map(str, waves))
    if (not requested or not requested <= _NIGERIA_W5_DATE_VISITS
            or frame.empty or 't' not in frame.index.names or not frame.columns.is_unique
            or set(map(str, frame.index.get_level_values('t'))) != requested
            or not set(_NIGERIA_W5_DATE_COLUMNS) <= set(frame.columns)):
        return frame
    extras = frame.columns.difference(_NIGERIA_W5_DATE_COLUMNS, sort=False)
    if len(extras) and frame.loc[:, extras].notna().to_numpy().any():
        return frame  # incompatible receipt must never discard recorded values
    out = frame.loc[:, list(_NIGERIA_W5_DATE_COLUMNS)]
    out.attrs = dict(frame.attrs)
    return out


def _nigeria_prepared_date_reports(root, prepared, ownership, waves):
    """Keep country date evidence tied to the prepared physical input."""
    selected = set(map(str, waves))
    dates = []
    for path in prepared:
        relative = path.relative_to(root)
        logical, _ = ownership[relative]
        visits = set(map(str, logical))
        # The bare country concat is not an independent Wave reporter. An
        # otherwise well-shaped report from the wrong physical input cannot
        # certify a missing selected report.
        stamp = [r for r in read_parquet_datetime_audit(path) or ()
                 if isinstance(r, dict) and r.get('country') == 'Nigeria'
                 and r.get('table') == 'interview_date'
                 and r.get('wave_folder') == relative.parts[1]
                 and str(r.get('wave')) in visits]
        _require_scoped_date_reports(stamp, 'Nigeria', 'interview_date', selected & visits)
        dates.extend(stamp)
    # Require the full selected set even if a path was never prepared.
    _require_scoped_date_reports(dates, 'Nigeria', 'interview_date', selected)
    return dates or None


def _owned_crop_month_wave_dates(footer, country, table, wave):
    """Admit exactly the original MONTH reports from the opened owner."""
    if footer is None:
        return None
    dates = footer._country_datetime_stamp()
    columns = _datetime_parse._date_receipt_columns(country, table, wave)
    if (not isinstance(dates, list) or len(dates) != len(columns)
            or any(not isinstance(r, dict) or r.get("from_cache")
                   for r in dates)):
        return None
    try:
        _require_crop_month_reports(dates, {wave: wave}, country)
    except DatetimeParseError:
        return None
    return dates


class _UnprovedScriptWave(WaveInputGenerationError):
    """An opened script-path wave parquet does not prove its current inputs (GH #2079)."""


class _UnbuildableScriptWave(_UnprovedScriptWave):
    """A refused wave parquet in a country with no ``_/Makefile`` (GH #2079):
    the Wave route cannot rebuild it, the Country loader can."""


# GH #2079: one token per process.  Under LSMS_NO_CACHE a launch adds it to
# the stamp, and the warm gate serves a script-path wave file only once this
# process has run its build under the lever: the file carries this token, or
# this process accepted it after its own launch (_WAVE_STAMP_BUILT).
_WAVE_STAMP_SESSION = secrets.token_hex(8)

# (absolute path, visit, key) of each script-path wave file this process
# accepted after its own launch under LSMS_NO_CACHE (PR #2225 review, F1), one
# entry for every visit the accepted stamp names.  Another process on the
# same data root may publish the same wave, with the same key and its own
# token, while this one builds; the check after the build accepts that file,
# and this record keeps the warm gate from rebuilding it again in this
# process, for any visit of its folder.  Read only under LSMS_NO_CACHE.
_WAVE_STAMP_BUILT: set[tuple[str, str, str]] = set()


def _script_wave_key(wave, table: str, input_hash=None) -> str | None:
    """The key a script-path wave parquet must carry for *wave* (GH #2079).

    ``Wave._input_hash`` plus the two country files the Wave key leaves out
    and the Country key hashes (``cmake=``, ``cscheme=``): ``_/Makefile``,
    whose wave rule is the recipe, and ``_/data_scheme.yml``.  ``None`` when
    the Wave key is ``None`` (nothing to verify: the read stays as before),
    and for the crosswalks, whose publishers are offline (GH #1468): no
    launch can ever stamp one, so a readable one stays readable.
    """
    if table in JSON_CACHE_METHODS:
        return None
    key = wave._input_hash(table) if input_hash is None else input_hash
    if key is None:
        return None
    cdir = wave.country.file_path / "_"
    return hashlib.sha256(json.dumps([
        key, cached_file_hash(cdir / "Makefile"),
        cached_file_hash(cdir / "data_scheme.yml")]).encode()).hexdigest()


def _wave_stamp_json(country, table: str, folders=None) -> str | None:
    """The stamp map a launch hands its child, for every visit of *table*'s
    script folders (or only *folders*).  A folder's one output serves all its
    visits (Tanzania 2008-15, Nigeria rounds), so each visit has its own key."""
    stamps = {}
    for visit in country.waves:
        wave = country[visit]
        if folders is not None and wave.wave_folder not in folders:
            continue
        if (table not in wave.data_scheme
                or not (wave.file_path / "_" / f"{table}.py").is_file()):
            continue
        key = _script_wave_key(wave, table)
        if key is not None:
            entry = stamps.setdefault(f"{country.name}/{wave.wave_folder}/{table}", {"visits": {}})
            entry["visits"][str(visit)] = key
    if not stamps:
        return None
    if _no_cache():
        for entry in stamps.values():
            entry["session"] = _WAVE_STAMP_SESSION
    return json.dumps(stamps, sort_keys=True)


def _build_lock(country, table: str) -> Path:
    return data_root(country.name) / "var" / f"{table}.build.lock"


@contextmanager
def _launch_wave_stamp(wave, table: str):
    """Scope a launch of *wave*'s *table* producer: its child gets the stamp.

    Until the scope ends, a rebuild elsewhere does not delete the output
    (GH #1748): callers keep it open until they have read the file."""
    token = _WAVE_STAMP_SCOPE.set(
        _wave_stamp_json(wave.country, table, folders={wave.wave_folder}))
    try:
        lock = _build_lock(wave.country, table)
        with _build_turns.launch(lock):
            with _build_turns.repair_lock(lock, wave.wave_folder, exclusive=False):
                yield
    finally:
        _WAVE_STAMP_SCOPE.reset(token)


def _stamp_child_env(env, stamp=None) -> None:
    """Hand a launched child its stamp: *stamp*, else this process's launch
    scope, else the stamp this process was itself launched with.  The last
    covers a producer that re-launches its own wave leaves (Niger's
    ``wave_producers.py`` inside a country recipe): its children build on the
    ancestor's behalf, so they carry the ancestor's key and session, and the
    bytes match what that ancestor's own launch wrote."""
    stamp = stamp or _WAVE_STAMP_SCOPE.get() or os.environ.get(_WAVE_STAMP_ENV)
    if stamp:
        env[_WAVE_STAMP_ENV] = stamp
    _build_turns.tell_child(env)  # GH #1748


def _wave_stamp_refusal(footer, wave, table: str, input_hash=None, *,
                        path=None, after_build: bool = False) -> str | None:
    """``None`` if *footer* proves *wave*'s current inputs, else the reason.

    The key is required everywhere: a file whose stamp does not name the
    visit's current :func:`_script_wave_key` is never served.  Under
    ``LSMS_NO_CACHE`` the warm gate (*after_build* false) also requires that
    this process has run the build under the lever: the stamp carries this
    process's token, or this process accepted the file at *path* after its
    own launch (``_WAVE_STAMP_BUILT``).  Two cases ask only for the key.  The check
    after this process's own build (*after_build*): another process on the
    same root may have published the same wave meanwhile, and a file with
    the current key is current whoever wrote it (PR #2225 review, F1).  And
    a country with no ``_/Makefile``, where the Wave route cannot rebuild
    (F2): under the lever the Country call rebuilds there, as it evicts
    every unhashed wave file (#479).
    """
    input_hash = wave._input_hash(table) if input_hash is None else input_hash
    want = _script_wave_key(wave, table, input_hash)
    if want is None:
        return None
    try:
        own = footer._country_hash_grade(input_hash) if footer is not None else "legacy"
    except UnicodeDecodeError:
        own = "stale"
    if own == "stale":
        # A producer that also writes its own key (Uganda crop) must agree.
        return "its own lsms_cache_hash names other inputs"
    stamp = footer._wave_stamp() if footer is not None else None
    if stamp is None:
        return "it carries no launch stamp (written before GH #2079, or outside the library)"
    visits = stamp.get("visits")
    if not isinstance(visits, dict) or visits.get(str(wave.year)) != want:
        return "its launch stamp names other inputs"
    if (not after_build and _no_cache() and stamp.get("session") != _WAVE_STAMP_SESSION
            and (path is None
                 or (os.path.abspath(path), str(wave.year), want) not in _WAVE_STAMP_BUILT)
            and (wave.country.file_path / "_" / "Makefile").exists()):
        return "LSMS_NO_CACHE is set and this process has not built it"
    return None


def _refuse_unbuildable_wave(wave, table: str, path, reason: str) -> None:
    """A refused output the Wave route cannot rebuild raises; never absence."""
    if not (wave.country.file_path / "_" / "Makefile").exists():
        # A warm Country call serves its var/ parquet and never reaches the
        # wave file, so the remedy clears the table first (PR #2225, F2).
        raise _UnbuildableScriptWave(
            f"{wave.country.name}/{wave.year}/{table}: refusing {path}: {reason}. "
            f"{wave.country.name} has no _/Makefile, so a direct Wave read cannot "
            f"rebuild it.  To rebuild it, run `lsms-library cache clear --country "
            f"{wave.country.name!r} --method {table}`, then "
            f"Country({wave.country.name!r}).{table}() (GH #2079).")


def _require_wave_stamp(wave, table: str, path, footer) -> None:
    """After a build, the same opened file must prove the current inputs.

    Only the key: under ``LSMS_NO_CACHE`` a file another process published
    with the current key while this one built is accepted, and recorded, for
    every visit its stamp names, so the warm gate does not rebuild it again
    in this process (PR #2225, F1; round-2 review, ruling 2026-12-21).
    """
    input_hash = wave._input_hash(table)
    reason = _wave_stamp_refusal(footer, wave, table, input_hash, after_build=True)
    if reason is not None:
        raise _UnprovedScriptWave(
            f"{wave.country.name}/{wave.year}/{table}: opened Wave parquet {path} "
            f"does not prove the current inputs: {reason}")
    want = _script_wave_key(wave, table, input_hash)
    if want is not None and _no_cache():  # as the token: only under the lever
        # The launch built the folder's one output, which serves every visit
        # its stamp names (Tanzania 2008-15, Nigeria's rounds): record them
        # all, so this process does not launch again for the folder's other
        # visits.  The warm gate checks a visit's key before this record, so
        # an entry whose key is no longer current never serves (PR #2225
        # round-2 review; ruling 2026-12-21).
        where = os.path.abspath(path)
        visits = (footer._wave_stamp() or {}).get("visits") or {}
        for visit, key in {**visits, str(wave.year): want}.items():
            if isinstance(key, str):
                _WAVE_STAMP_BUILT.add((where, str(visit), key))


def _replay_wave_stamp(path: Path | str, country: str, table: str, wave: str | None,
                       *, footer=None, physical_rows=None) -> None:
    """Replay the ``lsms_grain_audit`` stamp of a WAVE-level parquet (GH #868).

    Called at every place a wave parquet is read back instead of rebuilt --
    the YAML-path L2-wave hit and the script-path read in ``Wave.grab_data``,
    and ``run_make_target``'s read -- because a report filed INSIDE a wave
    build (a ``df_edit`` hook's ``reduce_to_agreed``, or an out-of-process
    wave script's) exists in no other process and is re-detectable from no
    other frame. Script Wave readers supply their already-opened snapshot
    of the footer. Their GH #2079 launch stamp is checked by the readers
    themselves (``_wave_stamp_refusal``), not here.
    """
    grain = read_parquet_grain_audit(path) if footer is None else footer._country_grain_stamp()
    _replay_grain_audit(grain, country, table, wave=wave)
    # GH #1045: the build-time date-parse report rides in the same parquet.
    if (country in {"Ethiopia", "Malawi", "Mali", "Niger"} and table == "crop_production"
            and _datetime_parse._date_receipt_columns(country, table, wave)):
        # Screen original ownership before replay rewrites country/table.
        # Nonstrict builds also publish caches that strict requests can use.
        dates = _owned_crop_month_wave_dates(footer, country, table, wave)
        if (country == "Ethiopia" and physical_rows == 0 and dates is not None
                and (empty_crop := _ETHIOPIA_EMPTY_CROP_READ.get()) is not None
                and empty_crop.wave == wave):
            empty_crop.physical_zero = True
        if _date_strict():
            request = _datetime_parse._STRICT_DATE_REQUEST.get()
            if request is None or (request.country, request.table) != (country, table):
                _require_crop_month_reports(dates, {wave: wave}, country)
    elif ((country, table) == ("Ethiopia", "crop_production")
          or ((country, table) == _MALAWI_CROP_MONTH[:2] and wave is None)):
        dates = None  # an unowned path or Country compiler cannot issue Wave proof
    else:
        dates = read_parquet_datetime_audit(path) if footer is None else footer._country_datetime_stamp()
    replay_datetime_audit(dates, country, table, wave=wave,
                          waves=None if wave is None else [wave])
    # A wave parquet's stamp is about that parquet: no wave filter (its
    # labels may be a round or source folder rather than ``wave``).
    _replay_missing_code_stamp(path, country, table, wave=wave)


def _replay_missing_code_stamp(path, country: str, table: str, *, wave=None, waves=None,
                               all_waves=None) -> None:
    """Replay a parquet's ``lsms_missing_code_audit`` stamp (GH #1983)."""
    reports = read_parquet_missing_code_audit(path)
    if reports:
        _missing_codes.replay_missing_code_audit(reports, country, table, wave=wave,
                                                 waves=waves, all_waves=all_waves)


def _replay_prepared_missing_codes(country, table: str, paths, waves) -> None:
    """Replay the missing-code stamps of a prepared Make transaction's outputs
    and its published candidate, for the waves served (GH #1983).

    Its own function, not inline in ``Country._aggregate_wave_data``, so that
    it can sit in ``_build_registry._EXCLUDED_CALLABLES`` with the other
    read gates (GH #908, #1040): an edit here moves no build fingerprint.
    """
    merged: list = []
    for path in paths:
        for report in read_parquet_missing_code_audit(path) or []:
            if report not in merged:
                merged.append(report)
    _missing_codes.replay_missing_code_audit(
        merged, country.name, table, waves=waves,
        all_waves=_missing_codes.wave_folders(country))


# Sites whose report is filed INSIDE a wave's build stage -- i.e. from within
# ``Wave.grab_data`` -- and so is re-detectable from no later frame.  Only these
# belong in a WAVE parquet's stamp.  Site 1 (``_normalize_dataframe_index``) and
# Site 2 (``Wave.cluster_features``) run AFTER grab_data, in the parent, and
# re-audit on every rebuild: freezing one of their reports into a wave parquet
# would let it outlive the loss it describes (a direct ``grab_data`` call outside
# ``_aggregate_wave_data`` sees a ledger nobody popped).
_WAVE_BUILD_SITES = frozenset({"reduce_to_agreed"})


def _wave_grain_audit(country: str, table: str, wave: str | None) -> list[dict] | None:
    """The reports this process's build of one WAVE filed for ``(country,
    table)``, for stamping into that wave's L2 parquet (GH #868).

    Filtered on the report's ``wave_folder`` (legacy fallback: ``wave``) and
    ``site``, leaving ``wave`` free to name a round within that folder.
    Not filtered on a ledger snapshot: the ledger de-duplicates identical reports, so a delta could
    miss a report an earlier call in the same process already filed.  A
    ``from_cache`` report is EXCLUDED, not carried: it was replayed from some
    earlier stamp, and this write is a cold rebuild of the wave -- what is
    true now is what the build just filed.
    """
    if wave is None:
        return None
    out = [r for r in _GRAIN_LEDGER.get((country, table), [])
           if str(r.get("wave_folder", r.get("wave"))) == str(wave)
           and r.get("site") in _WAVE_BUILD_SITES
           and not r.get("from_cache")]
    return out or None


# ---------------------------------------------------------------------------
# GH #675 -- a build degraded by an UNAVAILABLE source caches as fresh.
#
# The content hash covers the inputs a build DECLARED, not what it managed to
# READ.  The GH #515 fallback in ``Wave.grab_data`` drops a secondary ``dfs:``
# sub-df whose file cannot be fetched -- correctly: a partial-data checkout must
# not hard-fail -- and the parquet is then written WITHOUT the columns that
# sub-df alone supplied, under a perfectly valid hash.  Every later warm read
# graded it ``fresh``, at BOTH tiers (the L2-wave parquet re-served the damage
# even after the country parquet was deleted), so a transient fetch failure
# became permanent.  CotedIvoire ``cluster_features`` lost Latitude/Longitude
# that way.
#
# The record of what was dropped rides in the parquet (``lsms_build_drops``,
# see ``local_tools.read_parquet_build_drops``), filed here during the build the
# same way the grain audit is (``_GRAIN_LEDGER``; relayed across the
# wave-parallel fork by ``_parallel_waves``).  Each drop is classified by its
# CAUSE (``_drop_record``): ``unavailable`` (the source exists -- a file or a
# ``.dvc`` sidecar -- and could not be fetched) or ``config`` (a ``KeyError``:
# the file lacks a column the YAML names; or a ``file:`` naming no file and no
# sidecar: a typo'd path).  A parquet is DEGRADED when an ``unavailable`` drop
# cost a declared column, required OR ``optional: true`` (675-b, @ligon
# 2026-10-18: a transient fetch failure must not permanently cost an optional
# column either).  A ``config`` drop is recorded and NEVER graded: it re-drops
# identically on every rebuild, so a probe would find the file readable,
# rebuild, drop again and trip the #920 repeat detector every process --
# Burkina Faso's df_geo (#1050) is that shape, and is fixed at its source.  One
# that costs a REQUIRED column never reaches a stamp: ``grab_data`` raises.
#
# Both read gates then ask ``_degraded_cache_verdict``: if the dropped source
# can NOW be fetched (one probe per source per process, fast tiers only --
# local file, or sidecar + L1 blob; no WB download), the parquet is a miss and
# the table rebuilds -- the heal; if it still cannot, the stored frame is served
# with a ``DegradedCacheWarning`` naming the missing columns and the file.  A
# permanently unavailable source costs one probe per process -- measured
# ~1 s when it means a remote GET for an absent blob, milliseconds otherwise
# (47-64 s when the probe ran the full ``get_dataframe`` chain) -- and never a
# rebuild loop.  A key whose degraded parquet THIS process wrote is never
# re-probed, so the build that just failed to fetch does not immediately
# rebuild again (which would be a GH #920 ``repeat``).
#
# All of this is MECHANISM: it decides whether to serve, and stamps metadata a
# build already determined; no byte of frame content depends on it.  The
# callables are in ``_build_registry._EXCLUDED_CALLABLES`` and the three
# containers in ``_EXCLUDED_CONSTANTS``.
# ---------------------------------------------------------------------------

class DegradedCacheWarning(UserWarning):
    """A cached table has direct absence or declared coverage-unknown evidence.

    ``country``, ``table``, ``missing`` (the REQUIRED columns absent),
    ``missing_optional`` (the ``optional: true`` columns absent -- graded too
    since 675-b, when the cause was an unavailable source) and ``files`` (the
    unavailable sources, relative to the countries root) say what is wrong.
    ``coverage_unknown_required`` / ``coverage_unknown_optional`` name outputs
    affected by an explicit input interruption; ``input_drops`` retains their
    input names, present/absent state and source/drop provenance (GH1051E).
    This evidence does not establish lost rows or incorrect values.
    The table rebuilds by itself in the first process that can fetch the file;
    ``lsms-library cache clear --country <C>`` forces it.
    """

    def __init__(self, message: str, *, country: str, table: str,
                 missing: tuple = (), files: tuple = (),
                 missing_optional: tuple = (),
                 coverage_unknown_required: tuple = (),
                 coverage_unknown_optional: tuple = (), input_drops: tuple = ()):
        super().__init__(message)
        self.country = country
        self.table = table
        self.missing = missing
        self.missing_optional = missing_optional
        self.files = files
        self.coverage_unknown_required = coverage_unknown_required
        self.coverage_unknown_optional = coverage_unknown_optional
        self.input_drops = input_drops


# (country, table) -> drop records filed during this process's builds.
_BUILD_DROP_LEDGER: dict[tuple[str, str], list[dict[str, Any]]] = {}

# Cache keys -- (country, table) for L2-country, (country, table, wave) for
# L2-wave -- whose degraded parquet this process has already WRITTEN or already
# retried.  Never re-probed: one retry per key per process, at most.
_DEGRADED_ATTEMPTED: set[tuple] = set()

# source path (relative to countries_root) -> readable now?  One probe per
# source per process.
_SOURCE_PROBES: dict[str, bool] = {}


def build_drop_reports(country: str | None = None, table: str | None = None) -> list[dict]:
    """``dfs:`` sub-frames dropped by builds -- or replayed from the stamp of a
    parquet served -- in this process (GH #675).  Twin of :func:`grain_reports`.
    A record whose ``missing_required`` is non-empty marks a degraded build."""
    out: list[dict[str, Any]] = []
    for (c, t), reports in _BUILD_DROP_LEDGER.items():
        if country is not None and c != country:
            continue
        if table is not None and t != table:
            continue
        out.extend(reports)
    return out


def _file_build_drop(country: str, table: str, report: dict[str, Any]) -> None:
    """File one drop record for the cache writer (append unless identical)."""
    existing = _BUILD_DROP_LEDGER.setdefault((country, table), [])
    if report not in existing:
        existing.append(report)


def _forget_wave_build_drops(country: str, table: str, wave: str) -> None:
    """Clear this wave's BUILD-filed records before it is rebuilt: what is true
    of the wave now is what the build about to run files."""
    key = (country, table)
    if key in _BUILD_DROP_LEDGER:
        _BUILD_DROP_LEDGER[key] = [
            r for r in _BUILD_DROP_LEDGER[key]
            if r.get("from_cache") or str(r.get("wave")) != str(wave)]


def _wave_build_drops(country: str, table: str, wave: str) -> list[dict] | None:
    """The records this process's build of one WAVE filed, for its L2-wave stamp."""
    out = [r for r in _BUILD_DROP_LEDGER.get((country, table), [])
           if str(r.get("wave")) == str(wave) and not r.get("from_cache")]
    return out or None


def _stampable_build_drops(country: str, table: str) -> list[dict] | None:
    """Every record for ``(country, table)``, stripped of the process-local
    ``from_cache`` flag, for an L2-country stamp."""
    out: list[dict[str, Any]] = []
    for r in _BUILD_DROP_LEDGER.get((country, table), []):
        r = {k: v for k, v in r.items() if k != "from_cache"}
        if r not in out:
            out.append(r)
    return out or None


def _drop_record(wave: str, sub: str, exc: Exception, paths: list[Path],
                 supplies: Any) -> dict[str, Any]:
    """One dropped sub-df, classified (GH #675).

    Multi-file unavailable drops also carry ``files``: ordered, deduplicated
    tracked paths whose L1 blobs were absent. Legacy single-file stamps keep
    their original shape; old ambiguous multi-file stamps are not migrated.

    ``kind`` is ``config`` -- with ``cause`` ``missing-column`` (a ``KeyError``:
    the file loaded but lacks a column the YAML names) or ``no-such-source``
    (the ``file:`` names no file on disk AND no ``.dvc`` sidecar: a typo'd path)
    -- or ``unavailable`` (the source exists, as a file or a sidecar, and could
    not be fetched).  Only ``unavailable`` drops are ever graded degraded: a
    config drop re-drops identically on every rebuild, so a probe would find
    the file readable, rebuild, drop again and trip the GH #920 repeat
    detector every process.  Config drops are fixed at their source (#1050).
    """
    norm = list(dict.fromkeys(Path(os.path.normpath(p)) for p in paths))
    tiers = {p: source_tier(p) for p in norm}
    if isinstance(exc, KeyError):
        kind, cause = "config", "missing-column"
    elif any(tier is None for tier in tiers.values()):
        kind, cause = "config", "no-such-source"
    else:
        kind, cause = "unavailable", None
    # Retain the legacy representative file, including for older readers.
    target = next((p for p in norm if tiers[p] is None), norm[0])
    try:
        rel = target.relative_to(countries_root()).as_posix()
    except ValueError:
        rel = str(target)
    record = {"wave": wave, "sub": sub, "file": rel, "kind": kind, "cause": cause,
              "error": f"{type(exc).__name__}: {exc}"[:300],
              "supplies": [str(c) for c in (supplies or {})]}
    if kind == "unavailable" and len(norm) > 1:
        # GH1051(B): get_data stops at the first failed file, but the whole
        # subframe is dropped. Inspect all declared sidecars/L1 paths only;
        # never fetch or parse while recording this evidence.
        from .local_tools import _dvc_cache_path
        missing = []
        for path in norm:
            if tiers[path] == "dvc" and _dvc_cache_path(path) is None:
                try:
                    missing.append(path.relative_to(countries_root()).as_posix())
                except ValueError:
                    missing.append(str(path))
        if missing:
            record["files"] = missing
    return record


def _file_wave_drops(country: str, table: str, dropped: list[dict],
                     df: Any, scheme_entry: Any, *, input_lineage=None) -> None:
    """File one wave build's drops with the DECLARED columns each cost --
    ``missing_required`` and ``missing_optional`` -- judged against the frame
    after ``derived:``/``drop:``/``df_edit``, the same moment as the #323/#515
    guard.  A column a sibling sub-df supplies is not "missing"; a temporary
    column the scheme does not declare is never counted. Explicit lineage adds
    separate coverage-unknown fields, never recategorizing presence as absence.
    """
    have = (set(map(str, df.columns)) | {
        str(n) for n in df.index.names if n is not None}
        if isinstance(df, pd.DataFrame) else set())
    required = set(_required_scheme_columns(scheme_entry))
    optional = set(_optional_scheme_columns(scheme_entry))
    for rec in dropped:
        supplies = set(rec.pop("supplies", []) or [])
        rec["missing_required"] = sorted((required & supplies) - have)
        rec["missing_optional"] = sorted((optional & supplies) - have)
        # Separate evidence from direct absence: even a fully supplied sibling
        # cannot disprove an explicitly declared provider interruption (§3/§4).
        affected = {
            output: {"inputs": sorted(providers[rec["sub"]]),
                     "present": output in have}
            for output, providers in (input_lineage or {}).items()
            if output in required | optional and rec["sub"] in providers}
        if affected:
            rec["coverage_unknown_required"] = sorted(required & affected.keys())
            rec["coverage_unknown_optional"] = sorted(optional & affected.keys())
            rec["affected_outputs"] = affected
        _file_build_drop(country, table, rec)


def _drop_missing(d: dict) -> list[str]:
    """Directly absent columns or explicitly interrupted declared outputs."""
    return (list(d.get("missing_required") or []) + list(d.get("missing_optional") or [])
            + list(d.get("coverage_unknown_required") or [])
            + list(d.get("coverage_unknown_optional") or []))


def _degraded_drops(drops: Any) -> list[dict]:
    """The drop records that make a parquet DEGRADED: an ``unavailable``
    source whose drop cost a declared column, required OR optional (675-b,
    @ligon 2026-10-18).  A ``config`` drop is recorded and never graded (see
    :func:`_drop_record`); one that cost a REQUIRED column cannot reach a stamp
    at all -- ``grab_data`` raises first."""
    if not isinstance(drops, list):
        return []
    return [d for d in drops if isinstance(d, dict)
            and d.get("kind") == "unavailable" and _drop_missing(d)]


def _mark_degraded_written(key: tuple, drops: Any) -> None:
    """A degraded parquet was just written under ``key`` by THIS process."""
    if _degraded_drops(drops):
        _DEGRADED_ATTEMPTED.add(key)


def _probe_source(rel: str) -> bool:
    """Can the source at ``rel`` (relative to the countries root) be fetched now?

    FAST tiers only (``local_tools.source_fetchable_fast``): an untracked local
    file, or the DVC sidecar plus its L1 blob. After positively local cache-write
    EACCES/EROFS only, remote metadata existence is also availability evidence,
    not decode/rebuild proof. No ``DVCFS.open`` streaming or World Bank download
    runs here, and the file is not parsed.  Measured on a
    first probe per process: 0.01 s for a sidecar whose blob is cached; ~1 s
    for a blob absent locally (one direct remote GET, whether it fetches or
    finds nothing -- 1.10 s / 1.04 s; bounded by ``_ensure_dvc_pulled``'s
    retry policy); milliseconds for a path with no sidecar (which a new build
    classes ``config`` and never probes).  Through ``get_dataframe`` (the
    first-pass probe) an unfetchable source cost 47-64 s, falling through to
    the WB download.  The cost of the
    narrowing: a source reachable ONLY through the WB download does not
    auto-heal -- but with no sidecar and no file such a ``file:`` is classed
    ``config`` at build time (:func:`_drop_record`) and is never probed.
    Completed probes are memoised per process. A deferred advisory False is
    transient and is not memoised. Looked up on the module at call time so a
    test can patch the one seam.
    """
    if rel in _SOURCE_PROBES:
        return _SOURCE_PROBES[rel]
    from . import local_tools as _lt
    path = Path(rel)
    if not path.is_absolute():
        path = countries_root() / rel
    outcome = _lt._FastProbeOutcome()
    token = _lt._FAST_PROBE_OUTCOME.set(outcome)
    try:
        ok = bool(_lt.source_fetchable_fast(path))
    except DVCMetadataCompatibilityError:
        raise
    except Exception:  # noqa: BLE001 -- any failure to fetch is "still unavailable"
        ok = False
    finally:
        _lt._FAST_PROBE_OUTCOME.reset(token)
    if not outcome.suppressed:
        _SOURCE_PROBES[rel] = ok
    return ok


def _degraded_cache_verdict(drops: Any, key: tuple) -> tuple[str, str | None]:
    """Grade a parquet's drop record at a read gate (GH #675).

    Returns ``("complete", None)`` when no drop cost a required column,
    ``("rebuild", reason)`` when a dropped source is readable now and this key
    has not been retried in this process (the caller treats the parquet as a
    miss), else ``("serve", None)`` -- serve it, and warn.
    """
    degraded = _degraded_drops(drops)
    if not degraded:
        return "complete", None
    if key in _DEGRADED_ATTEMPTED:
        return "serve", None
    healed = set()
    for drop in degraded:
        if "files" in drop:
            sources = drop["files"]
            # Do not let malformed metadata or vacuous all([]) claim healing.
            if (not isinstance(sources, list) or not sources
                    or not all(isinstance(p, str) and p for p in sources)):
                continue
        else:
            sources = [str(drop["file"])] if drop.get("file") else []
        if sources and all(_probe_source(path) for path in sources):
            healed.update(sources)
    healed = sorted(healed)
    if not healed:
        return "serve", None
    _DEGRADED_ATTEMPTED.add(key)
    condition = ("built with " if any(d.get("affected_outputs") for d in degraded)
                 else "built without ")
    return "rebuild", (f"degraded: {condition}{_describe_missing(degraded)} "
                       f"because {', '.join(healed)} could not be read; it can "
                       f"be read now (GH #675)")


def _describe_missing(degraded: list[dict]) -> str:
    """``required column(s) [...]`` and/or ``optional column(s) [...]``."""
    req = sorted({c for d in degraded for c in d.get("missing_required") or []})
    opt = sorted({c for d in degraded for c in d.get("missing_optional") or []})
    parts = ([f"required column(s) {req}"] if req else []) + (
        [f"optional column(s) {opt}"] if opt else [])
    if any(d.get("affected_outputs") for d in degraded):
        parts = [f"entirely absent {part}" for part in parts]
    for field, label in (("coverage_unknown_required", "required"),
                         ("coverage_unknown_optional", "optional")):
        affected = sorted({c for d in degraded for c in d.get(field) or []})
        if affected:
            parts.append(f"coverage unknown for {label} output(s) {affected}")
    return " and ".join(parts)


def _warn_degraded_serve(country: str, table: str, drops: Any,
                         path: Path | str, wave: str | None = None,
                         stacklevel: int = 3) -> None:
    """Say, loudly and specifically, that a degraded parquet is being served.

    *stacklevel* counts from this function: the default names the caller of
    the read gate that called it (``Country._read_l2_country_cache`` ->
    ``load_dataframe_with_dvc``); ``Wave._read_l2_wave_cache`` passes 5 so its
    warning still names ``grab_data``'s caller (GH #1040)."""
    degraded = _degraded_drops(drops)
    if not degraded:
        return
    missing = tuple(sorted({c for d in degraded for c in d.get("missing_required") or []}))
    missing_optional = tuple(sorted(
        {c for d in degraded for c in d.get("missing_optional") or []}))
    unknown_required = tuple(sorted(
        {c for d in degraded for c in d.get("coverage_unknown_required") or []}))
    unknown_optional = tuple(sorted(
        {c for d in degraded for c in d.get("coverage_unknown_optional") or []}))
    input_drops = tuple(d for d in degraded if d.get("affected_outputs"))
    locations = []
    multifile = False
    for drop in degraded:
        sources = drop.get("files")
        if (isinstance(sources, list) and sources
                and all(isinstance(p, str) and p for p in sources)):
            locations.append(sources)
            multifile = True
        else:
            locations.append([str(drop.get("file"))])
    files = tuple(sorted({path for sources in locations for path in sources}))
    detail = "; ".join(
        f"wave {d.get('wave')}: sub-df '{d.get('sub')}' ({', '.join(sources)}) "
        f"-> {_drop_missing(d)} [{d.get('error')}]"
        + (f"; declared input interruption: {d['affected_outputs']}"
           if d.get('affected_outputs') else "")
        for d, sources in zip(degraded, locations))
    status = ("and those required sources have not all been restored to this "
              "cached build in this process. " if multifile else
              "and that file still cannot be fetched in this process. ")
    where = f"{country}/{wave}/{table}" if wave else f"{country}/{table}"
    condition = ("with " if input_drops else "WITHOUT declared ")
    qualification = (" This is coverage-unknown evidence, not proof of lost rows "
                     "or wrong values." if input_drops else "")
    warnings.warn(DegradedCacheWarning(
        f"{where}: serving a cached table {condition}"
        f"{_describe_missing(degraded)}.{qualification}  The build that wrote {path} could "
        f"not read {', '.join(files)} and dropped it (the GH #515 "
        f"optional-sub-df fallback), {status} It will be rebuilt automatically by the first process "
        f"that can fetch it from disk or the DVC blob cache; `lsms-library "
        f"cache clear --country {country}` forces a rebuild now (GH #675).  "
        f"Detail: {detail}",
        country=country, table=table, missing=missing, files=files,
        missing_optional=missing_optional,
        coverage_unknown_required=unknown_required,
        coverage_unknown_optional=unknown_optional, input_drops=input_drops),
        stacklevel=stacklevel)


def _replay_build_drops(drops: Any, country: str, table: str) -> None:
    """File a served WAVE parquet's drop record, so the L2-country parquet
    built from it carries it forward (the #868 replay, for drops)."""
    if not isinstance(drops, list):
        return
    for d in drops:
        if isinstance(d, dict):
            _file_build_drop(country, table, {**d, "from_cache": True})


# ---------------------------------------------------------------------------
# GH #323 -- SITE 2: the household -> cluster projection in Wave.cluster_features.
#
# A SECOND, hardcoded grain collapse, entirely separate from the declared-index
# one in `_normalize_dataframe_index` (Site 1).  Countries that declare
# ``i: <HHID>`` in their `cluster_features` idxvars (17 of them, so the YAML can
# merge a household-level GPS frame) hand `Wave.cluster_features` a
# HOUSEHOLD-grain table, which is then reduced to the declared ``(t, v)`` cluster
# grain -- BEFORE `_normalize_dataframe_index` ever sees it.  So Site 1's audit
# cannot see this loss: by the time it runs, the rows are already gone.
#
# The reduction was justified by a comment, and by nothing else:
#
#     "Region/Rural/District are invariant within a cluster by construction of
#      the LSMS-ISA sampling design."
#
# Prose is not enforcement.  The claim fails exactly where a cluster code is
# unique only WITHIN a district (or a region, or an enumeration area): two
# genuinely different clusters collide on one ``v``, and the collapse then keeps
# one of their Regions and throws the other away.  The output is not a lossy
# summary of the input -- it is a WRONG ROW, attributing one cluster's district to
# another's households.  Under Design B (SkunkWorks/grain_aggregation_policy.org:
# NO AGGREGATION IN CORE) the answer is not to teach core a better reducer; it is
# to CHECK the invariant the comment merely asserted, and be loud when it fails.
# Same machinery as Site 1: `_audit_index_collapse` + `_record_grain_report`, so
# the finding is stamped into the L2 parquet and replayed on every warm read.
#
# GPS: THE LAST EXCEPTION, AND IT IS GONE (Ethan, 2026-07-13).
# `Latitude`/`Longitude` used to be reduced with `.mean()` -- a cluster centroid --
# on the theory that household GPS is genuinely per-household and so varies within
# a cluster by design, making it a false positive for the audit and a legitimate
# thing for core to average.  The corpus says otherwise.  Measured across every cell
# where the `.mean()` could fire:
#
#   Malawi 2010-11   768 clusters    0 averaged   <- no-op
#   Malawi 2013-14   204 clusters  188 averaged
#   Malawi 2016-17   881 clusters    0 averaged   <- no-op
#   Malawi 2019-20   819 clusters    0 averaged   <- no-op
#   Niger  2021-22   555 clusters    0 averaged   <- no-op
#
# In FOUR OF FIVE cells the `.mean()` is a provable no-op: the published GPS *is*
# the cluster's (displaced) fix, stamped onto each household -- it was never
# household GPS at all.  In the fifth it averages points a median of 148 km and up
# to 783 km apart, which is not a centroid, it is a BROKEN CLUSTER KEY -- and that
# same cell is already warning for Region (93), District (165) and Rural (131).
# The averaging was not summarising a cluster; it was smearing two clusters
# together and hiding the evidence.
#
# So GPS is now audited and reduced exactly like every other column, and core
# performs NO aggregation here at all.  Measured cost of the flip: ZERO new warning
# cells -- every cell whose count it raises was already warning, and both silent GPS
# cells stay silent.  The NO-AGGREGATION-IN-CORE contract
# (SkunkWorks/grain_aggregation_policy.org) now has no exception left in it.
#
# (An analyst who genuinely wants a cluster centroid computes one -- that is what
# transformations.py is for.  A country whose survey really does record per-household
# GPS has put a household-level column in a cluster-grain table; the fix is to move
# the column, not to teach core to average.)
# ---------------------------------------------------------------------------


def _collapse_to_cluster_grain(
    df: pd.DataFrame,
    keep_levels: list[str],
    country: str | None = None,
    wave: str | None = None,
) -> pd.DataFrame:
    """Project household-grain ``cluster_features`` onto the ``(t, v)`` grain.

    Audits the projection BEFORE performing it -- one line later the evidence is
    gone, and the parquet that gets cached is written from the collapsed frame,
    which is why no downstream instrument (Site 1's audit included) can see this
    loss.  Every column is treated alike: audited for destruction, then one
    household's row is SELECTED (``most_complete_row``).  Core does not aggregate
    -- not even GPS (see above).

    GH #871: this used to reduce with ``groupby().first()``, which skips NA *per
    column*, so where households in a cluster disagreed it did not even return
    one of the source rows -- it assembled a row out of the first non-null value
    of each column INDEPENDENTLY, a household composite existing nowhere in the
    survey.  That was named here as the reason to audit, and the audit stays; the
    projection now serves an OBSERVED household row.  Measured corpus cost of the
    flip at this site: 77 served rows change, all of them
    ``Latitude``/``Longitude``, in clusters where one household has no GPS fix
    (``slurm_logs/gh871_grain_census/``).
    """
    if not keep_levels:
        return df

    dropped_levels = [lvl for lvl in df.index.names if lvl not in keep_levels]

    # AUDIT BEFORE DESTROYING -- on a frame from which the levels being PROJECTED
    # AWAY have already been removed.  That removal is load-bearing and is the one
    # subtlety here: ``_audit_index_collapse`` compares WHOLE ROWS via
    # ``reset_index()``, and ``i`` is DISTINCT BY CONSTRUCTION within a cluster.
    # Leave it in and every cluster with two households looks "destructive" --
    # ~100% false positives, and the 11 Uganda clusters that genuinely disagree on
    # Region are buried in the noise.  (Not hypothetical: the first cut of this
    # patch did exactly that, and reported 2,304 destroyed rows for Uganda 2019-20
    # instead of 947.  It was caught only by the test asserting that a LOSSLESS
    # projection stays silent.)
    #
    # What is left is the real question: do the households of one cluster disagree
    # about the CLUSTER'S OWN attributes?  If they do, the cluster id is not a
    # cluster id.
    audit_frame = df.droplevel(dropped_levels) if dropped_levels else df
    report = _audit_index_collapse(audit_frame, keep_levels)
    if report is not None:
        report.update(country=country, table='cluster_features', wave=wave,
                      site='Wave.cluster_features')
        _record_grain_report(report)

    # GH #871: SELECT one of the cluster's households, not a composite of them.
    # `Derivation` never votes on which household is served -- it is a
    # library-computed provenance flag, not survey content.
    return most_complete_row(df, keep_levels,
                             exclude={_DERIVATION_COLUMN}
                             if _DERIVATION_COLUMN in df.columns else ())


def _sum_min_count_1(x):
    """Sum that yields NA (not 0.0) when every value in the group is missing.

    ``Series.sum()`` defaults to ``min_count=0``, so an all-NA group sums to
    ``0.0``.  For an additive measure column that is a FABRICATION -- it asserts a
    hard zero where the survey recorded nothing.  GH #323.
    """
    return x.sum(min_count=1)


def most_complete_row(df: pd.DataFrame, levels: list[str],
                      exclude: Iterable[str] = ()) -> pd.DataFrame:
    """Select the MOST COMPLETE row of each group -- core's one row selector.

    GH #871.  Core's three index collapses used to reduce their reducer-free
    columns with ``groupby().first()``, and ``first()`` is not "the first row":
    it returns the first non-null value of EACH COLUMN INDEPENDENTLY.  A group
    whose rows disagree was therefore served a per-column COMPOSITE -- a record
    that exists nowhere in the survey -- and a reader had no way to tell that
    from a group whose rows agreed.  (The 2026-07-13 doctrine called the
    composite "completion"; @ligon reversed it on 2026-09-12.  The argument is
    recorded in ``tests/test_gh323_grain_contract.py``'s module docstring.)

    Core now SELECTS AN OBSERVED ROW, and to keep that selection informative
    rather than arbitrary it selects the most complete one:

    - completeness = the count of non-NA cells over ``df.columns`` minus
      ``exclude``.  Callers exclude three things, and the rule behind all three
      is that the served value does not come from the selected row, so the
      column has no standing to choose it:
        * the additive measures (``_ADDITIVE_MEASURE_COLUMNS``), summed;
        * ``Price`` on food_acquired whenever Quantity or Expenditure is
          summed. Under Q-2104 (c), a summed group has no single quote.
          A one-row group keeps its own Price.
        * ``Derivation``, on EITHER branch -- it is a LIBRARY-COMPUTED provenance
          flag rather than survey content, so it must never break a tie between
          two SURVEY rows, not even on the selection branch where it rides along
          with the row it was written on (@ligon, 2026-09-12).
    - ties break on ORIGINAL ORDER, so a group whose rows are equally complete
      is served its first row -- what the old reducer did when nothing was
      missing.
    - a row carrying NaN in a declared index level is STILL DELETED OUTRIGHT, by
      the ``dropna=True`` default of the groupby that forms the groups
      (GH #323 §3b -- reported, not fixed; this must not change it silently).

    THE SELECTION DEPENDS ON INPUT ORDER (GH #837, disclosed under @ligon's
    2026-12-01 ruling, which keeps the rule as served).  Where a group's rows
    disagree but are equally complete -- the usual case for an attribute that
    every row records -- the tie-break serves whichever disagreeing row arrives
    first.  That row is not a majority, an average or a verified value.  Today
    the household frames reach Site 2 sorted by household id within each
    cluster, so the first row is the lowest-numbered household.  Measured
    2026-12-02 on development ``d72af44fc`` by calling this function on the
    same household frames reversed:

    - Tanzania ``cluster_features``: ``Rural`` changes in 76 of the 264
      contested clusters (2019-20: 16 of 36), ``District`` in 55 of 118 and
      ``Region`` in 2 of 3.
    - Ethiopia ``cluster_features``: the GPS fix changes in 13 of 38
      (2013-14), 22 of 72 (2015-16) and 18 of 73 (2021-22) EAs whose
      households carry distinct fixes.

    The audit reports these groups (``_audit_index_collapse``,
    ``GrainCollapseWarning``, ``grain_reports()``) but does not resolve them.
    See each country's ``CONTENTS.org`` ("Ruled and disclosed").

    Returns the selected rows narrowed to the ``levels`` index and sorted by
    key, so the shape and row order are exactly what
    ``groupby(level=levels).first()`` returned before #871.

    Called INLINE at each of the three sites -- never through a wrapper -- so
    that the selection and ``_audit_index_collapse`` stay in the same function,
    which is what ``tests/test_gh323_explicit_reducers.py`` proves statically.
    That test knows this function BY NAME: a selector core can reach is exactly
    as dangerous as a raw ``groupby().first()`` and is guarded identically.
    """
    cols = [c for c in df.columns if c not in set(exclude)]
    score = df[cols].notna().sum(axis=1)
    keys = pd.DataFrame({"_pos": np.arange(len(df)), "_score": score.to_numpy()},
                        index=df.index)
    grouped = keys.groupby(level=list(levels), observed=True, sort=False)
    # ``transform('max')`` rather than a reducer, for two reasons.  It keeps this
    # helper free of the groupby reducers the AST guard hunts for (the guard's
    # subject is the SITES, which must audit; this helper is the mechanism).  And
    # -- load-bearing -- it yields NaN for a row whose key is NaN (groupby
    # dropna=True), so the ``eq`` below is False there and such a row can never
    # be selected: NaN-key rows keep being deleted, per GH #323 §3b.  Verified on
    # pandas 3.0.2.
    best = grouped["_score"].transform("max")
    candidates = keys[keys["_score"].eq(best)]
    key_index = candidates.index
    surplus = [lvl for lvl in key_index.names if lvl not in levels]
    if surplus and len(key_index.names) > len(surplus):
        key_index = key_index.droplevel(surplus)
    # First surviving candidate per key == highest score, earliest row.
    positions = candidates.loc[~key_index.duplicated(keep="first"), "_pos"].to_numpy()

    out = df.iloc[positions]
    surplus = [lvl for lvl in out.index.names if lvl not in levels]
    if surplus and len(out.index.names) > len(surplus):
        out = out.droplevel(surplus)
    if isinstance(out.index, pd.MultiIndex) and list(out.index.names) != list(levels):
        out = out.reorder_levels(list(levels))
    return out.sort_index()


@build_transform()
def _normalize_dataframe_index(
    df: pd.DataFrame,
    schema_entry: dict[str, Any],
    wave: str | None,
    table_name: str | None = None,
    country: str | None = None,
) -> pd.DataFrame:
    """
    Reorder and reduce a dataframe's MultiIndex to match the declared schema.

    - Reorders index levels to match the declared order.
    - Drops unexpected index levels.
    - Synthesizes missing 't' levels for wave-specific tables.
    - Sums duplicate entries for the measures in ``_ADDITIVE_MEASURE_COLUMNS``
      and unions ``Derivation`` for those groups. A ``food_acquired`` group
      that sums either quantity or expenditure leaves ``Price`` blank (#2104).
      A single record keeps its own quote or missing value.
      Selects one observed row of the group for every other column via
      ``most_complete_row``, the group's most complete row (GH #871).  It used
      to keep "the first row per group", which was never what it did: pandas'
      ``groupby().first()`` is a per-column first-non-null and returned a
      COMPOSITE of several rows.
    - GH #323: AUDITS that collapse first, while the pre-collapse frame still
      exists, and reports any destroyed rows loudly (or fatally, under
      ``LSMS_GRAIN_STRICT``).  ``country`` is carried only so the report can name
      the cell; it does not affect the transformation.
    """

    if not isinstance(df, pd.DataFrame):
        return df

    declared = _declared_index_levels(schema_entry)
    if not declared:
        return df

    current_names = list(df.index.names)

    # Older files can carry the item under the household name. The
    # reader already preserves j for cluster and market prices (#2297).
    # Dropping an unrecognized i before restoring j can collapse distinct
    # items into a single row for the remaining levels.
    # When the schema wants 'j' (not 'i') and the frame carries the swapped 'i'
    # but no 'j', restore the name so the level survives.  Household tables
    # (declared 'i') and tables declaring both i and j are untouched.
    if ('j' in declared and 'i' not in declared
            and 'i' in current_names and 'j' not in current_names):
        df = df.rename_axis(index={'i': 'j'})
        current_names = list(df.index.names)

    # Add synthetic levels when declared but missing (e.g., 't' for wave outputs)
    missing_levels = [lvl for lvl in declared if lvl not in current_names]
    absent_levels: list[str] = []
    if missing_levels:
        df = df.reset_index()
        for level in missing_levels:
            if level == "t" and wave is not None:
                df[level] = wave
        # Only set_index with declared levels that actually exist in the DataFrame
        available = [lvl for lvl in declared if lvl in df.columns]
        # GH #323: a declared level that is NEITHER an index level NOR a column is
        # silently dropped here -- the index is narrowed behind the caller's back,
        # which MANUFACTURES the duplicate tuples that the collapse below then
        # destroys.  Two chained silent failures.  Record it so the collapse report
        # can name it as the root cause (and so it is loud even when, by luck, the
        # narrowed index stays unique).  Measured occurrences today: zero.
        absent_levels = [lvl for lvl in declared if lvl not in df.columns]
        if available:
            df = df.set_index(available)
        current_names = list(df.index.names)

    # Report the narrowing even when the narrowed index happens to stay UNIQUE --
    # a silently narrowed index is a defect regardless of whether it also
    # manufactured duplicates this time.  (When it DID manufacture them, the
    # collapse report below names these levels as the likely root cause.)
    if absent_levels and df.index.is_unique:
        _record_grain_report({
            "levels": [lvl for lvl in declared if lvl in df.index.names],
            "rows": int(len(df)), "dropped": 0, "destroyed": 0,
            "conflicting_groups": 0, "nan_key_rows": 0,
            "missing_levels": absent_levels,
            "country": country, "table": table_name, "wave": wave,
        })

    # Reorder levels to match declaration
    present_declared = [lvl for lvl in declared if lvl in current_names]
    if present_declared:
        remaining = [lvl for lvl in current_names if lvl not in present_declared]
        try:
            df = df.reorder_levels(present_declared + remaining)
        except (ValueError, TypeError):
            pass  # level count mismatch or non-hierarchical index; keep original order

    # Drop any unexpected index levels (but keep at least one, and only on MultiIndex)
    extra_levels = [lvl for lvl in df.index.names if lvl not in declared]
    if (
        extra_levels
        and isinstance(df.index, pd.MultiIndex)
        and len(df.index.names) > len(extra_levels)
    ):
        try:
            df = df.droplevel(extra_levels)
        except ValueError:
            pass  # Cannot drop levels; keep original index

    # Aggregate duplicates if any remain
    if not df.index.is_unique:
        present_levels = [lvl for lvl in declared if lvl in df.index.names]
        from .feature import (_ADDITIVE_MEASURE_COLUMNS, _numeric_additive_operands,
                              _reduce_food_price)
        additive = _ADDITIVE_MEASURE_COLUMNS.get(table_name) if table_name else None
        present_additive = [c for c in (additive or ()) if c in df.columns]
        reduce_price = _reduce_food_price(table_name, df.columns)
        # Convert unordered categoricals to strings so the groupby below works
        for col in df.columns:
            if hasattr(df[col], 'cat') and not df[col].cat.ordered:
                if col in present_additive:
                    # Preserve real NA separately from literal 'nan'/'None':
                    # the checked operand path must refuse those tokens.
                    df[col] = df[col].astype('string')
                else:
                    df[col] = df[col].astype(str).replace({'nan': pd.NA, 'None': pd.NA, '<NA>': pd.NA})
        # GH #514/#323: collapsing a non-unique canonical index silently
        # DISCARDS the dropped rows.  For additive-measure tables
        # (food_acquired, whose source legitimately records the same item across
        # several transactions per (t,v,i,j,u,s)) SUM the additive columns, and
        # serve a per-unit Price blank on each summed row (ruling Q-2104 (c),
        # 2026-12-20: a sum of quotes is no quote); every other row keeps the
        # Price it was recorded with, or its blank.
        # Every other column is SELECTED, not reduced: `most_complete_row` serves
        # one observed row of the group (GH #871).
        # Single source of truth for the additive column map lives in feature.py
        # (imported lazily to avoid an import cycle).
        # GH #323: AUDIT BEFORE DESTROYING.  This is the only moment at which the
        # evidence exists -- one line further down the dropped rows are gone, and
        # the parquet we cache is written from the collapsed frame, which is why
        # every previous instrument (the old warning, diagnostics'
        # _check_duplicate_index, any scan of var/) reported "clean".
        report = _audit_index_collapse(df, present_levels)
        if report is not None and present_additive and not report.get("unauditable"):
            # The additive SUM is lossless over the columns it RECONCILES -- the
            # additive measures themselves, plus a per-unit ``Price``, which is
            # blank on a summed row by ruling (Q-2104 (c)) -- so a disagreement
            # confined to those is expected and is NOT reported as destruction.
            # The summed rows' own quotes are not served (before the ruling they
            # were replaced by Expenditure / Quantity); that loss is the ruling's,
            # not the audit's to report.  A disagreement in any OTHER
            # column still is, so RE-AUDIT on what the sum does not fix rather than
            # silencing the whole report.
            #
            # GH #323: silencing wholesale was safe only while `food_acquired` was
            # the sole entry, because every column it carries is reconciled.
            # `assets` is not like that: `Age` is genuinely per-unit (Nigeria W2's
            # per-unit roster disagrees on it within 7,029 groups per round) and NO
            # reducer preserves it at (t, i, j).  Registering `assets` as additive
            # under the old rule would have traded a recovered `Value` total for a
            # SILENT `Age` destruction -- the #323 disease, reintroduced by its own
            # fix.  Losslessness is per column, so the audit must be too.
            reconciled = list(present_additive)
            if reduce_price:
                reconciled.append('Price')
            # GH #871: on THIS branch `Derivation` is reconciled too -- the union
            # of the summed rows' keys carries every one of them, so a
            # purchased+derived mix is lossless rather than destroyed.  Only on
            # this branch: on the selection branch the served row carries its own
            # key and a two-key group IS a disagreement the audit must report.
            if _DERIVATION_COLUMN in df.columns:
                reconciled.append(_DERIVATION_COLUMN)
            residual = _audit_index_collapse(
                df.drop(columns=reconciled), present_levels)
            if residual is None:
                report = None            # provably lossless once reconciled
            elif not residual.get("unauditable"):
                # An UNAUDITABLE residual is never silenced -- "we could not check"
                # must not be downgraded to "it is fine"; keep the full report.
                report = dict(report,
                              destroyed=residual["destroyed"],
                              conflicting_groups=residual["conflicting_groups"],
                              additive_reconciled=reconciled)

        # GH #871: SELECT an observed row for every column core does not reduce.
        # The additive measures are excluded from the completeness score because
        # their served value does not come from the selected row (they are
        # summed; `Price` is blank on a summed row, Q-2104 (c)).  `Derivation` is
        # excluded on BOTH branches, deliberately: it is a library-computed
        # provenance flag rather than survey content, so it must never decide
        # which of two SURVEY rows is served -- not even on the selection branch,
        # where it rides along with the row it was written on.
        reduced = set(present_additive)
        if _DERIVATION_COLUMN in df.columns:
            reduced.add(_DERIVATION_COLUMN)
        if reduce_price:
            # Blank on a summed row a few lines below (ruling Q-2104 (c)), so its
            # served value there does not come from the selected row either --
            # the same reason the additive measures are excluded (@ligon,
            # 2026-09-12).  A one-row group serves its own row's Price.
            reduced.add('Price')
        selected = most_complete_row(df, present_levels, exclude=reduced)

        if present_additive:
            # GH #323: `sum` defaults to min_count=0, so a group in which EVERY
            # value is NA sums to 0.0 -- fabricating a hard zero where the truth is
            # "unknown".  (`.first()` had the opposite vice: it silently DELETED such
            # groups -- a #323-class row loss in its own right.)  min_count=1 yields
            # NA instead, and _finalize_result's dropna(how='all') then drops the row
            # honestly.  Measured: removes 103,902 fabricated Value=0 rows in Niger
            # and 478 in Nigeria, restores both to baseline row counts, and leaves the
            # recovered Value sums and every food_acquired total byte-identical.
            # (country.py:2089 already uses min_count=1 for exactly this reason.)
            #
            # GH #871: `grouped[...].sum(min_count=1)` is the CYTHON spelling of
            # `_sum_min_count_1` (kept, documented and directly tested in
            # tests/test_assets_additive.py).  0.12 s against 51.8 s on a
            # 400k-row / 200k-group frame, because a Python groupby callable
            # makes pandas `deepcopy` `df.attrs` once PER GROUP.  Not a
            # micro-optimisation: with `Derivation` added as a third such column
            # it was the difference between GhanaLSS `food_acquired` collapsing
            # and a 20-minute test timeout.
            #
            # It is IDENTICAL TO WITHIN ONE ULP, not byte-identical, and that is
            # a BEHAVIOUR CHANGE #871 did not ask for -- state it rather than
            # round it away.  Cython sums PAIRWISE where `Series.sum` accumulates
            # in order, so a group of 3+ floats can land on a neighbouring
            # double: measured on GhanaLSS 1998-99 `food_acquired`, 392 of
            # 161,176 groups differ, at a maximum relative difference of 4e-16.
            # Column totals, the NA pattern and every dtype are unchanged.
            numeric = _numeric_additive_operands(
                df, present_additive, f"{country or '?'}/{table_name}")
            grouped = numeric.groupby(level=present_levels, observed=True)
            sums = grouped[present_additive].sum(min_count=1)
            overlay = {c: sums[c] for c in present_additive}
            if _DERIVATION_COLUMN in df.columns:
                # A sum of N rows is derived if ANY input row was: the served
                # provenance is the UNION of the inputs' keys, not one of them.
                overlay[_DERIVATION_COLUMN] = _union_derivation_keys_by_group(
                    df[_DERIVATION_COLUMN], present_levels, selected.index)
            if reduce_price:
                # Ruling Q-2104 (c) (maintainer, 2026-12-20): a summed group
                # has no single recorded price, so its Price is blank; a
                # one-row group keeps its own recorded Price, or its blank.
                # (Until then Price = Expenditure / Quantity on EVERY row of a
                # frame holding a duplicate key.)
                summed = grouped.size().reindex(selected.index).to_numpy() > 1
                overlay['Price'] = selected['Price'].mask(summed)
            df = selected.assign(**overlay)
        else:
            df = selected

        if report is not None:
            report.update(country=country, table=table_name, wave=wave,
                          missing_levels=absent_levels or None,
                          additive=bool(present_additive))
            _record_grain_report(report)

    return df
