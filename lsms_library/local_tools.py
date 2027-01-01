"""Low-level tooling shared by wave-level scripts and the Country class.

This is the catch-all utility module that backs the library's data
access, ID handling, categorical-mapping lookup, and wave-level feature
extraction helpers. Most user-facing scripts only need a small slice of
it; the library's public-facing alias ``lsms_library.tools`` points
here.

Key functions
-------------
- :func:`get_dataframe` — the single entry point for reading
  ``.dta``/``.csv``/``.parquet`` files. Fallback chain: local file on
  disk → DVC filesystem → World Bank NADA download. Wave-level scripts
  should always use this over :func:`pd.read_stata` or
  :func:`dvc.api.open` directly.
- :func:`to_parquet` — the single entry point for writing parquet
  caches. Redirects relative paths to ``data_root()`` via
  :func:`_resolve_data_path`, which infers country/wave from the call
  stack so a wave-level script writing ``foo.parquet`` lands under
  ``~/.local/share/lsms_library/{Country}/{wave}/_/foo.parquet``.
- :func:`df_data_grabber` — the YAML path's extraction engine. Given a
  source ``.dta`` file and ``idxvars``/``myvars`` mappings (with
  optional formatting functions), returns a DataFrame with the
  canonical index and columns.
- :func:`format_id` — canonical string-format helper for household,
  cluster, and person IDs. Handles both numeric and string inputs with
  optional zero-padding. Auto-applied to ``idxvars`` by
  :func:`df_data_grabber`, but NOT to ``myvars`` — see ``CLAUDE.md``.
- :func:`id_walk` — applies a country's ``updated_ids`` mapping to
  rewrite household IDs into a canonical wave's coordinates.  A
  single-pass rename (GH #1245): every id goes to its own target, chains
  are never followed.  Exactly once: each wave is classified from its
  own ids (:func:`_walk_partition`) and an already-walked wave is left
  alone, so running ``id_walk`` twice produces the same result.  The
  ``df.attrs['id_converted']`` flag remains as a fast path; losing it
  (e.g. via :meth:`.merge`, or a table derived from a served one) is not
  a correctness hazard.
- :func:`panel_ids` — returns households observed in at least two
  waves after applying ``id_walk``.
- :func:`map_index` — remaps an old parquet's index structure to the
  new scheme declared in ``data_info.yml``.
- :func:`get_categorical_mapping` — reads a named org-mode table
  (typically ``harmonize_food``, ``unit``, ``shocks``) from the
  country's ``categorical_mapping.org`` and returns it as a dict.
- :func:`get_formatting_functions` — loads the per-wave Python module
  of formatting helpers referenced by ``data_info.yml``.

Conventions
-----------
Scripts in ``{Country}/{wave}/_/`` run from that directory, so
``../Data/file.dta`` is the standard relative path. :func:`get_dataframe`
and :func:`to_parquet` both rely on :func:`_resolve_data_path` to
translate such paths to either a source location or a cache location
under ``data_root()``.

See ``CLAUDE.md`` for the full anti-pattern list and data-access rules.
"""
from __future__ import annotations

from . import _wave_column_schema
from ._build_registry import build_transform
from ligonlibrary.dataframes import from_dta
import pyreadstat
import codecs
import csv
import contextvars
import struct
import tempfile
import numpy as np
import pandas as pd
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from contextlib import contextmanager
from datetime import date
import warnings
import yaml
import json
import difflib
import io
import re
import types
from pyarrow.lib import ArrowInvalid
from functools import lru_cache
from pathlib import Path
import configparser
import errno
import os
import ast
import hashlib
import ssl
import time
import uuid
import threading
import socket
import stat
from urllib.parse import urlsplit, unquote
from importlib.resources import files
from dvc.api import DVCFileSystem
from dvc.config import Config as DVCConfig, ConfigError as DVCConfigError
from ._dvc_runtime import (
    DVCMetadataCompatibilityError, RuntimeDVCFileSystem,
)
import pyreadstat
import inspect
from typing import Any
from .paths import data_root, var_path, wave_data_path, countries_root
from .null_read_audit import check_read
# GH #1045: the build-time calendar parser, re-exported so wave scripts import
# it from local_tools beside df_data_grabber / to_parquet.
from .datetime_parse import parse_datetime, assign_datetime, datetime_reports  # noqa: F401
from .config import s3_creds_path as _s3_creds_path

# Initialize DVC filesystem once and reuse it.
#
# The runtime ``config={"cache": {"dir": ...}}`` override pins the
# DVC object cache to a user-writable location under ``data_root()``,
# so the same ``LSMS_DATA_DIR`` controls both the parquet cache
# (L2-country and L2-wave tiers) and the DVC blob cache (L1).
# Without this override, the cache falls back to
# ``{_COUNTRIES_DIR}/.dvc/cache`` which is unwritable in pip-installed
# layouts.
#
# The override also makes the DVCFileSystem cache-read fast path
# (``DataFileSystem._get_fs_path`` iterating ``["cache", "remote", "data"]``)
# resolve into a populated directory, so any blob present at
# ``{_DVC_CACHE_DIR}/{md5[:2]}/{md5[2:]}`` is served from local disk
# instead of streaming from S3.  See ``_ensure_dvc_pulled`` below for
# the warming side of the round-trip.
#
# Similarly, the ``credentialpath`` override on the ``ligonresearch_s3``
# remote redirects DVC's S3 credential lookup away from the packaged
# (and in pip-installed layouts, read-only) ``.dvc/s3_creds`` path to
# the user-writable ``s3_creds_path()``.  DVC is lazy about credential
# validation: the file at this path does not need to exist at
# ``DVCFileSystem`` construction time.  The auto-unlock pass later in
# ``lsms_library/__init__.py`` populates it before the first S3 access.
_PACKAGE_ROOT = Path(__file__).resolve().parent
# GH #436: import-time snapshot of the countries config-tree root.  Honors
# ``LSMS_COUNTRIES_ROOT`` set *before* import (the worktree model); does not
# track a later override + ``countries_root.cache_clear()`` in-process.
_COUNTRIES_DIR = countries_root()
_DVC_CACHE_DIR = data_root() / "dvc-cache"
_DVC_CACHE_DIR.mkdir(parents=True, exist_ok=True)
def _s3_explicit_credentials() -> dict[str, str]:
    """Reader credentials as EXPLICIT dvc_s3 config keys, or ``{}``.

    ``credentialpath`` alone is not enough, and the reason is worth
    stating because the failure it produces is a bare
    ``PermissionError: Forbidden`` from inside s3fs with nothing naming
    the cause.  ``dvc_s3`` implements that option as::

        shared_creds = config.get("credentialpath")
        if shared_creds:
            os.environ.setdefault("AWS_SHARED_CREDENTIALS_FILE", shared_creds)

    which loses to an ambient AWS environment two different ways:

    1. ``setdefault`` -- if ``AWS_SHARED_CREDENTIALS_FILE`` is already
       exported, our path is discarded outright and never consulted.
    2. Even when it does apply, the shared *credentials file* sits BELOW
       ``AWS_ACCESS_KEY_ID`` / ``AWS_SECRET_ACCESS_KEY`` in botocore's
       resolution order, so exported keys win.

    Anyone with AWS credentials exported for unrelated work therefore
    reads this bucket with *their* identity, gets 403 on every blob, and
    is given no hint why.  ``access_key_id`` / ``secret_access_key``
    (``dvc_s3.S3FileSystem._prepare_credentials``) instead become the
    ``key`` / ``secret`` passed straight to ``S3FileSystem``, which are
    explicit credentials and outrank both.

    Returns ``{}`` when the file is absent or unparseable, so the
    ``credentialpath`` fallback below still governs -- notably for a user
    whose own AWS credentials or instance role legitimately grant access.
    Values are never logged.
    """
    path = _s3_creds_path()
    try:
        if not path.exists() or path.stat().st_size == 0:
            return {}
        parser = configparser.ConfigParser()
        parser.read(path)
        for section in parser.sections():
            key_id = parser[section].get("aws_access_key_id")
            secret = parser[section].get("aws_secret_access_key")
            if key_id and secret:
                creds = {"access_key_id": key_id, "secret_access_key": secret}
                token = parser[section].get("aws_session_token")
                if token:
                    creds["session_token"] = token
                return creds
    except (OSError, configparser.Error):
        # Unreadable or malformed -> fall back to credentialpath.
        pass
    return {}


def _has_selected_reader_remote() -> bool:
    dvc_dir = _COUNTRIES_DIR / ".dvc"
    if not (dvc_dir / "config").is_file():
        return False
    try:
        config = DVCConfig(dvc_dir, validate=False)
    except (DVCConfigError, OSError):
        # Do not add an override to a config that could not be read.
        # Ordinary Repo initialization remains the authority on its errors.
        return False
    remote = config.get("remote", {}).get("ligonresearch_s3", {})
    url = remote.get("url") if isinstance(remote, dict) else None
    return isinstance(url, str) and bool(url)


def _build_dvcfs() -> RuntimeDVCFileSystem:
    config: dict[str, Any] = {"cache": {"dir": os.fspath(_DVC_CACHE_DIR)}}
    # The credential override completes a named remote; a local-only repo
    # with a .dvc/config is valid and supplies no URL for that override.
    if _has_selected_reader_remote():
        config["remote"] = {
            "ligonresearch_s3": {
                # Kept as the fallback for the case where the creds
                # file does not exist yet; see _s3_explicit_credentials.
                "credentialpath": str(_s3_creds_path()),
                **_s3_explicit_credentials(),
            },
        }
    return RuntimeDVCFileSystem(os.fspath(_COUNTRIES_DIR), config=config)


DVCFS = _build_dvcfs()


def refresh_s3_credentials() -> bool:
    """Rebuild :data:`DVCFS` so it picks up newly-written reader credentials.

    ``DVCFS`` is constructed when this module is imported, which happens
    *before* ``lsms_library/__init__.py`` runs the auto-unlock that writes
    the credentials file.  On a first-ever import there is therefore
    nothing for :func:`_s3_explicit_credentials` to read, and the
    singleton would be left on the ``credentialpath`` fallback that an
    ambient AWS environment defeats.  ``__init__`` calls this once after
    unlocking.

    No-op (and cheap) when the credentials were already present at import
    or are still unavailable, so the common path builds ``DVCFS`` exactly
    once.  Consumers resolve the singleton at call time
    (``from .local_tools import DVCFS`` inside a function body), so
    rebinding the module global is enough.

    Returns True if the singleton was rebuilt.
    """
    global DVCFS
    if not _s3_explicit_credentials() or not _has_selected_reader_remote():
        return False
    if DVCFS.repo.config.get("remote", {}).get(
            "ligonresearch_s3", {}).get("access_key_id"):
        return False  # already built with explicit credentials
    DVCFS = _build_dvcfs()
    return True


@contextmanager
def _dvc_working_directory(path):
    """Temporarily switch the process working directory.

    ``Repo.pull(targets=[...])`` resolves targets against ``os.getcwd()``,
    not against the repo root, so callers must change directory before
    invoking it.  ``country.py`` has its own copy at module level; this
    one is duplicated here to avoid a circular import.
    """
    previous = Path.cwd()
    os.chdir(path)
    try:
        yield
    finally:
        os.chdir(previous)


#: Bounded retry for a single-blob S3 fetch before giving up to the streaming
#: fallback (see :func:`_get_file_with_retry`).  Overridable via env for
#: constrained / flaky-egress hosts.
_FETCH_ATTEMPTS = int(os.getenv("LSMS_FETCH_ATTEMPTS", "3"))
_FETCH_BASE_DELAY = 0.5  # seconds; doubled per retry


def _is_transient_fetch_error(exc: BaseException) -> bool:
    """Whether *exc* is a transient remote-read error worth retrying.

    Concurrent multipart S3 downloads (s3fs ``_download_file_part_concurrent``)
    occasionally corrupt a TLS record under heavy parallel load -- e.g. a
    ``make -jN`` country build fetching several large ``.dta`` blobs at once --
    raising ``ssl.SSLError('... DECRYPTION_FAILED_OR_BAD_RECORD_MAC ...')`` or
    ``aiohttp.ClientPayloadError('Response payload is not completed')``.  These
    are not connectivity failures (a retry succeeds) and not the same as
    ``FileNotFoundError`` (wrong cache layout), which must NOT be retried.
    """
    if isinstance(exc, FileNotFoundError):
        return False
    if isinstance(exc, (ConnectionError, TimeoutError, ssl.SSLError)):
        return True
    name = type(exc).__name__
    msg = str(exc)
    return (
        name in {"ClientPayloadError", "ClientError", "ClientOSError",
                 "ServerTimeoutError", "ServerDisconnectedError",
                 "IncompleteRead", "ReadTimeoutError", "ConnectTimeoutError"}
        or "DECRYPTION_FAILED" in msg
        or "BAD_RECORD_MAC" in msg
        or "payload is not completed" in msg
    )


# GH1051D; ledger §3–§5. Private advisory state, never a build/read gate.
_FAST_CONNECT_SECONDS = 5.0
_FAST_CONNECT_LIMIT = 16
class _FastConnectState:
    # Opaque runtime state, like the existing ContextVar state: never a
    # serializable build constant. No fingerprint exclusion is needed.
    def __init__(self):
        self.lock = threading.Lock()
        self.pid = os.getpid()
        self.epoch = 0
        self.owner = None
        self.windows = []


_FAST_CONNECT_STATE = _FastConnectState()
_FAST_PROBE_OUTCOME = contextvars.ContextVar("_fast_probe_outcome", default=None)


def _reset_fast_connect_windows():
    """Release references without closing clients another caller may own."""
    state = _FAST_CONNECT_STATE
    with state.lock:
        state.epoch += 1
        released, owner = state.windows, state.owner
        state.windows = []
        state.owner = None
    # Drop last references outside the lock; SDK finalizers may perform IO.
    del released, owner


def _fast_connect_after_fork():
    # Never acquire a lock inherited from a vanished parent's thread.
    state = _FAST_CONNECT_STATE
    state.lock = threading.Lock()
    state.pid = os.getpid()
    _reset_fast_connect_windows()


if hasattr(os, 'register_at_fork'):
    os.register_at_fork(after_in_child=_fast_connect_after_fork)


def _fast_frozen(value):
    """Opaque comparison only; never format/log this effective configuration."""
    if value is None or type(value) in (str, bool, int, float):
        return value
    if isinstance(value, dict) and all(type(k) is str for k in value):
        return tuple((k, _fast_frozen(v)) for k, v in sorted(value.items()))
    if type(value) in (list, tuple):
        return tuple(_fast_frozen(v) for v in value)
    raise ValueError('unsupported advisory configuration')


def _fast_authority(url):
    parsed = urlsplit(url)
    if (parsed.scheme not in ('http', 'https') or not parsed.hostname
            or parsed.username or parsed.password or parsed.fragment):
        raise ValueError('unsupported advisory authority')
    return (parsed.scheme, parsed.hostname.lower(),
            parsed.port or (443 if parsed.scheme == 'https' else 80))


def _fast_scope(remote, fs):
    """Resolve wrapper options normally, but NEVER touch a fresh native .fs."""
    from dvc_s3 import S3FileSystem
    if type(fs) is not S3FileSystem:
        return None
    try:
        path = remote.path.removeprefix('s3://')
        bucket, _, prefix = path.partition('/')
        if (not re.fullmatch(r'[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]', bucket)
                or '..' in bucket or ':' in path or '?' in path or '#' in path):
            return None
        args = fs.fs_args  # existing normal backend preparation, no native client
        sdk_config = args.get('config_kwargs', {})
        s3 = sdk_config.get('s3', {})
        if (sdk_config.get('proxies') or any(os.environ.get(k) for k in (
                'HTTP_PROXY', 'HTTPS_PROXY', 'ALL_PROXY', 'http_proxy', 'https_proxy', 'all_proxy'))):
            return None  # a target URL does not prove the proxy route connected
        if (s3.get('use_accelerate_endpoint') or s3.get('use_dualstack_endpoint')
                or s3.get('addressing_style') not in (None, 'auto', 'path', 'virtual')):
            return None
        repo = DVCFS.repo
        # Environment values stay opaque, including credentials/proxies. No files
        # or credential getters are consulted. Static retained sessions do not
        # reread a profile file during this finite window.
        environment = tuple(sorted((k, v) for k, v in os.environ.items()
                            if k.startswith('AWS_') or k.upper() in {
                                'HTTP_PROXY', 'HTTPS_PROXY', 'ALL_PROXY', 'NO_PROXY',
                                'SSL_CERT_FILE', 'SSL_CERT_DIR', 'REQUESTS_CA_BUNDLE'}))
        owner = (DVCFS, repo, os.path.realpath(_COUNTRIES_DIR),
                 os.path.realpath(_DVC_CACHE_DIR), environment)
        config = _fast_frozen((repo.config, fs.config, args))
        return (owner, repo.config['core'].get('remote'), remote.path,
                type(fs), config, bucket, prefix, s3.get('addressing_style', 'auto'))
    except (AttributeError, TypeError, ValueError, KeyError):
        return None


def _fast_route(fs, bucket):
    """Already-populated S3 route/auth/session metadata only; no SDK getters."""
    from aiobotocore.credentials import AioCredentials
    from botocore.credentials import Credentials
    from s3fs import S3FileSystem
    try:
        native = vars(fs).get('fs')
        if type(native) is not S3FileSystem:
            return None
        state = vars(native)
        session, general, creator = (state.get(k) for k in ('session', '_s3', '_s3creator'))
        if session is None or general is None or creator is None:
            return None
        cached = state.get('cache_regions')
        buckets = vars(creator).get('_buckets') if cached else None
        if cached and (type(buckets) is not dict or vars(creator).get('_client') is not general):
            return None
        client = buckets.get(bucket, general) if cached else general
        discovery = bool(cached and bucket not in buckets)
        http = client._endpoint.http_session
        sessions = vars(http).get('_sessions')
        if sessions is None or (sessions and all(s.closed for s in sessions.values())):
            return None
        # s3fs can refresh the general client even when routing to a bucket client.
        general_sessions = vars(general._endpoint.http_session).get('_sessions')
        if general_sessions is None or (general_sessions and all(s.closed for s in general_sessions.values())):
            return None
        credentials = vars(client._request_signer).get('_credentials')
        if state.get('anon') is True:
            if credentials is not None:
                return None
        elif type(credentials) not in (AioCredentials, Credentials):
            return None  # refreshable, deferred or unknown provider
        elif credentials.method not in ('explicit', 'shared-credentials-file', 'config-file'):
            return None
        elif credentials.method != 'explicit' and vars(session).get('_credentials') is not credentials:
            return None
        authority = _fast_authority(client.meta.endpoint_url)
        return (native, session, general, creator, client, credentials,
                http, authority, discovery, cached)
    except (AttributeError, TypeError, ValueError):
        return None


def _fast_same_route(left, right):
    return (left is not None and right is not None
            and all(a is b for a, b in zip(left[:7], right[:7]))
            and left[7:] == right[7:])


def _fast_connect_error(error, source, scope, route):
    from botocore.exceptions import ConnectTimeoutError, EndpointConnectionError
    from aiohttp import (ClientConnectorError, ClientConnectorSSLError,
                         ClientConnectorCertificateError, ClientProxyConnectionError)
    if type(error) not in (ConnectTimeoutError, EndpointConnectionError):
        return False
    if type(error) is EndpointConnectionError:
        cause = error.kwargs.get('error')
        if cause is None:
            cause = error.__cause__
        if not (type(cause) is socket.gaierror or (
                isinstance(cause, ClientConnectorError)
                and not isinstance(cause, (ClientConnectorSSLError,
                                           ClientConnectorCertificateError,
                                           ClientProxyConnectionError)))):
            return False
    if getattr(error, 'response', None) is not None or route is None:
        return False
    try:
        url = error.kwargs['endpoint_url']
        parsed = urlsplit(url)
        authority = _fast_authority(url)
        scheme, host, port = route[7]
        bucket = scope[5]
        virtual = (scheme, bucket + '.' + host, port)
        if authority not in (route[7], virtual):
            return False
        if scope[7] == 'path' and authority != route[7]:
            return False
        if scope[7] == 'virtual' and authority != virtual and not host.startswith(bucket + '.'):
            return False
        if type(error) is EndpointConnectionError and isinstance(cause, ClientConnectorError):
            if cause.host.lower() != authority[1] or (cause.port or port) != authority[2]:
                return False
        key = source.removeprefix('s3://').split('/', 1)[1]
        expected = '/' + (key if authority == virtual else bucket + '/' + key)
        # An explicit endpoint can already name the virtual-host bucket.
        if host.startswith(bucket + '.') and authority == route[7]:
            expected = '/' + key
        allowed = {expected}
        if route[8]:  # retained general client is about to discover this bucket
            allowed.add('/' if authority == virtual else '/' + bucket)
        return unquote(parsed.path) in allowed and not parsed.query
    except (AttributeError, TypeError, ValueError, KeyError, IndexError):
        return False


class _FastProbeOutcome:
    """Per invocation, never a persisted or source-memoized result."""
    def __init__(self):
        self.suppressed = False
        self.scope = self.route = self.fs = self.remote = None
        self.epoch = None
        self.errors = 0
        self.failure_authority = None
        self.eligible = True

    def observe(self, fs, source, destination, error):
        self.errors += 1
        route = _fast_route(fs, self.scope[5]) if self.scope else None
        if self.route is None:
            self.route = route
        try:
            # Before cleanup: even a zero-byte temp proves response/progress.
            progressed = Path(destination).exists()
        except OSError:
            progressed = True
        positive = _fast_connect_error(error, source, self.scope, route)
        authority = _fast_authority(error.kwargs['endpoint_url']) if positive else None
        if self.failure_authority is None:
            self.failure_authority = authority
        self.eligible &= (not progressed and _fast_same_route(self.route, route)
                          and positive and authority == self.failure_authority)
        if not self.eligible:
            self.clear()

    def clear(self):
        # A response or unknown outcome conservatively invalidates old in-flight
        # publishers too. No IO under the transition lock.
        with _FAST_CONNECT_STATE.lock:
            _FAST_CONNECT_STATE.epoch += 1
            released = _FAST_CONNECT_STATE.windows
            _FAST_CONNECT_STATE.windows = []
        del released


def _fast_window_select(outcome, remote, fs):
    pid = os.getpid()
    if pid != _FAST_CONNECT_STATE.pid:
        _fast_connect_after_fork()
    scope = _fast_scope(remote, fs)
    outcome.remote = remote
    now = time.monotonic()
    # Route metadata is inspected outside the lock. Entries are immutable after
    # insertion; publication verifies the epoch captured by this transition.
    with _FAST_CONNECT_STATE.lock:
        entries = list(_FAST_CONNECT_STATE.windows)
    valid = [entry for entry in entries
             if entry[0] > now and _fast_same_route(entry[4], _fast_route(entry[3], entry[2][5]))]
    with _FAST_CONNECT_STATE.lock:
        # Only the snapshot was validated. Preserve later publications, and
        # retain ALL live entries as well as the snapshot until mutex exit:
        # pruning or the owner/options transitions below may drop a last owner
        # whose SDK finalizer can perform IO.
        released = _FAST_CONNECT_STATE.windows
        _FAST_CONNECT_STATE.windows = [e for e in released
            if not any(e is s for s in entries) or any(e is v for v in valid)]
        if scope is not None:
            owner = scope[0]
            old = _FAST_CONNECT_STATE.owner
            if old is None or not (old[0] is owner[0] and old[1] is owner[1] and old[2:] == owner[2:]):
                _FAST_CONNECT_STATE.windows.clear()
                _FAST_CONNECT_STATE.epoch += 1
                _FAST_CONNECT_STATE.owner = owner
            # Same alias/path with changed effective options invalidates its old
            # generation. Distinct routes may coexist up to the finite cap.
            changed = [e for e in _FAST_CONNECT_STATE.windows if e[2][1:3] == scope[1:3] and e[2][3:] != scope[3:]]
            if changed:
                _FAST_CONNECT_STATE.windows[:] = [e for e in _FAST_CONNECT_STATE.windows if not any(e is c for c in changed)]
                _FAST_CONNECT_STATE.epoch += 1
            for entry in _FAST_CONNECT_STATE.windows:
                # A late publication survives pruning for the next caller, but
                # this caller may select only an identity it route-validated.
                if any(entry is v for v in valid) and entry[2][1:] == scope[1:]:
                    outcome.suppressed = True
                    outcome.fs = entry[3]  # SELECT retained route, no fresh native
                    return entry[3]
        outcome.scope, outcome.fs = scope, fs
        outcome.epoch = _FAST_CONNECT_STATE.epoch
    return fs


def _fast_window_publish(outcome):
    if not (outcome.scope and outcome.eligible and outcome.errors >= 2
            and _fast_same_route(outcome.route, _fast_route(outcome.fs, outcome.scope[5]))):
        return
    current = _fast_scope(outcome.remote, outcome.fs)
    if (current is None or current[0][0] is not outcome.scope[0][0]
            or current[0][1] is not outcome.scope[0][1] or current != outcome.scope):
        return
    now = time.monotonic()
    deadline = now + _FAST_CONNECT_SECONDS
    with _FAST_CONNECT_STATE.lock:
        released = list(_FAST_CONNECT_STATE.windows)
        _FAST_CONNECT_STATE.windows[:] = [e for e in released if e[0] > now]
        if outcome.epoch != _FAST_CONNECT_STATE.epoch:
            return
        # No sliding extension, replacement or cross-scope eviction at capacity.
        if (len(_FAST_CONNECT_STATE.windows) < _FAST_CONNECT_LIMIT
                and not any(e[2][1:] == outcome.scope[1:] for e in _FAST_CONNECT_STATE.windows)):
            _FAST_CONNECT_STATE.windows.append((deadline, outcome.epoch, outcome.scope,
                                          outcome.fs, outcome.route))


def _get_file_with_retry(fs, src: str, dst: str, *,
                         attempts: int | None = None,
                         base_delay: float = _FETCH_BASE_DELAY,
                         sleep=time.sleep, _fast_probe=None) -> None:
    """``fs.get_file(src, dst)`` with bounded retry on transient TLS errors.

    Re-raises ``FileNotFoundError`` immediately (the caller then tries the next
    cache layout).  Retries transient errors (see
    :func:`_is_transient_fetch_error`) with exponential backoff, cleaning up any
    partial ``dst`` between attempts; re-raises once ``attempts`` is exhausted
    or the error is non-transient (the caller then falls through to the
    streaming fallback).  ``sleep`` is injectable for tests.
    """
    attempts = attempts if attempts is not None else _FETCH_ATTEMPTS
    for attempt in range(max(1, attempts)):
        try:
            fs.get_file(src, dst)
            return
        except FileNotFoundError as exc:
            if _fast_probe is not None:
                _fast_probe.observe(fs, src, dst, exc)
            raise
        except Exception as exc:  # noqa: BLE001 -- classify, then retry or re-raise
            if _fast_probe is not None:
                _fast_probe.observe(fs, src, dst, exc)
            try:
                Path(dst).unlink()
            except OSError:
                pass
            if attempt + 1 >= attempts or not _is_transient_fetch_error(exc):
                raise
            sleep(base_delay * (2 ** attempt))


def _local_cache_write_denied(error, temporary_path=None) -> bool:
    """Positive EACCES/EROFS evidence for a known local cache operation.

    With a get_file error, only its primary failing filename naming the exact
    local destination qualifies. A remote/absent/ambiguous filename does not.
    Callers omit temporary_path only for direct local mkdir/rename operations.
    """
    if not isinstance(error, OSError) or error.errno not in (errno.EACCES, errno.EROFS):
        return False
    if temporary_path is None:
        return True
    if error.filename is None:
        return False
    try:
        return os.path.abspath(os.fsdecode(error.filename)) == os.path.abspath(os.fspath(temporary_path))
    except (TypeError, ValueError):
        return False


def _remote_md5_available(fs, source_keys) -> bool:
    """Best-effort metadata only, on the two already-resolved DVC keys."""
    for source in source_keys:
        try:
            if fs.exists(source):
                return True
        except Exception:  # availability probe only; no extra retry or decoder
            continue
    return False


def _ensure_dvc_pulled(fn, *, _metadata_on_local_write_denied: bool = False) -> bool | None:
    """Best-effort warm of the local DVC cache for a tracked path.

    The hot path (cache hit) is two ``os.path.exists`` calls and a tiny
    YAML parse -- no DVC Python API, no ``DVCFS.repo``, no index walk.

    On a cache miss this downloads the blob directly from the configured
    S3 remote, bypassing ``Repo.fetch``.  Why bypass: ``Repo.fetch`` is
    decorated with ``@locked``, which routes through ``lock_repo``
    (``dvc/repo/__init__.py:38``).  That context manager calls
    ``Repo._reset()`` on entry and exit, dropping the cached
    ``Repo.index``.  The next access rebuilds the index by walking
    every ``.dvc`` sidecar in the countries tree (~93s on Lustre,
    invariant of the actual blob's size).  Pyinstrument profiling
    confirmed ~78s of that goes into ``StorageMapping.__getitem__``
    alone.  We have everything we need without going there: the md5
    from the parsed sidecar, the destination cache path, and an
    authenticated ``S3FileSystem`` from ``DVCFS.repo.cloud.get_remote``.
    A direct ``s3.get_file`` is ~0.1s for a 165 KB blob; the speedup
    over ``Repo.fetch`` is ~850x.  As a side effect, concurrent callers
    fetching different blobs no longer contend on ``.dvc/tmp/lock`` --
    we never take the DVC repo lock at all.

    See ``slurm_logs/HANDOFF_2026-05-07.org`` for the empirical
    investigation (lock contention reproducer, batched-fetch bench,
    pyinstrument profile, and the direct-S3 timing experiment).

    Earlier history: ``slurm_logs/DESIGN_dvc_layer1_caching.md``
    landed the ``Repo.fetch``-based design that this function used to
    have; that design moved the DVC index work from ``DVCFS.open``'s
    streaming fallback to a single ``Repo.fetch`` call per cache miss,
    which was a big improvement, but still paid the index walk cost
    on every miss.  The current bypass eliminates it.

    Every operational error is swallowed. Ordinary callers retain the
    best-effort/None warming contract and streaming fallback. Only the fast
    heal probe opts into metadata availability after positively local
    EACCES/EROFS: at most two exists checks, not proof of decoding/rebuilding.
    """
    _fast_probe = _FAST_PROBE_OUTCOME.get() if _metadata_on_local_write_denied else None
    try:
        # Try several interpretations of fn to find the .dvc sidecar.
        # Wave scripts pass cwd-relative paths like '../Data/foo.dta'.
        # Interactive callers may pass countries-relative paths like
        # 'Niger/2018-19/Data/foo.dta'.  Both forms must work.
        fn_path = Path(fn)
        candidates = []
        if fn_path.is_absolute():
            candidates.append(fn_path)
        else:
            candidates.append((Path.cwd() / fn_path).resolve())
            candidates.append((_COUNTRIES_DIR / fn_path).resolve())

        abs_path = None
        for c in candidates:
            if (c.parent / f"{c.name}.dvc").exists():
                abs_path = c
                break
        if abs_path is None:
            return  # no sidecar found at any interpretation; not DVC-tracked

        sidecar = abs_path.parent / f"{abs_path.name}.dvc"
        with sidecar.open(encoding="utf-8") as fh:
            sidecar_data = yaml.safe_load(fh)
        md5 = sidecar_data["outs"][0]["md5"]
        # Check both DVC 2.x and DVC 3.0 cache layouts.  DVC 3.x is
        # backward-compatible and reads from both.  Most blobs in the
        # LSMS countries repo land in the legacy flat layout because
        # the existing .dvc sidecars carry md5-dos2unix hashes from
        # the original DVC 2.x dvc-adds; new sidecars (post-migration)
        # would use the DVC-3.0 files/md5/ subpath layout.  See
        # https://dvc.org/doc/user-guide/upgrade for the version
        # history.
        cache_layouts = (
            _DVC_CACHE_DIR / md5[:2] / md5[2:],                  # DVC 2.x
            _DVC_CACHE_DIR / "files" / "md5" / md5[:2] / md5[2:], # DVC 3.x
        )
        if any(p.exists() for p in cache_layouts):
            return  # cache hit -- DVCFS.open() will serve from local
        # NB: an earlier ``rel_path = abs_path.relative_to(_COUNTRIES_DIR)``
        # guard lived here -- it was needed when the cache-miss path called
        # ``Repo.fetch(targets=[str(rel_path)])`` and would have produced a
        # NoOutputOrStageError otherwise.  The bypass below uses md5 +
        # cache_layouts directly and has no such requirement; the guard
        # was actively harmful when ``abs_path`` resolves under a worktree
        # whose path doesn't share a prefix with the imported
        # ``_COUNTRIES_DIR`` (e.g. a wave script in a worktree but
        # importing lsms_library from a separate main checkout via the
        # venv's ``.pth`` file -- ``relative_to`` raises ``ValueError``
        # and the function silently bails without fetching).  We don't
        # need the path to be inside ``_COUNTRIES_DIR`` to fetch the blob;
        # we only need its md5, which we already have.

    except (OSError, yaml.YAMLError, KeyError, IndexError, TypeError):
        # Bad sidecar shape (None / wrong type), missing 'outs'/'md5' key,
        # corrupt YAML, or filesystem error -> bail to streaming.  Programmer
        # bugs (NameError, AttributeError) propagate.
        return

    # Cache-miss path: download the blob directly from the S3 remote,
    # bypassing ``Repo.fetch`` entirely.
    #
    # Why bypass: ``Repo.fetch`` is decorated with ``@locked``, which
    # routes through ``lock_repo`` (``dvc/repo/__init__.py:38``).  That
    # context manager calls ``Repo._reset()`` both on entry and on exit,
    # which drops the cached ``Repo.index`` (``@cached_property``).  The
    # next access rebuilds the index via ``Index.from_repo(self)`` --
    # walking every ``.dvc`` sidecar in the countries tree on Lustre.
    # Pyinstrument confirms this is the dominant cost: ~78s in
    # ``StorageMapping.__getitem__`` per ``Repo.fetch`` call, ~93s total
    # wall-clock per call regardless of file size (122 KB and 2.7 MB
    # both took ~95s end-to-end -- the actual S3 GET is rounding error).
    #
    # We don't need any of that.  We have:
    #   1. The blob's md5 (from the .dvc sidecar, parsed above).
    #   2. The cache target path (``cache_layouts[0]``).
    #   3. The S3 remote ``fs`` and ``path`` from ``DVCFS.repo.cloud``.
    # That's enough for a direct ``fsspec.get_file`` call: ~0.1s for a
    # 165 KB blob, dominated by the S3 GET roundtrip.  No index walk,
    # no repo.lock acquisition, no ``_reset`` thrash.  Concurrent
    # callers fetching different blobs no longer contend at all.
    #
    # See ``slurm_logs/HANDOFF_2026-05-07.org`` for the empirical
    # investigation that established the ~850x speedup over
    # ``Repo.fetch``.
    # The bypass is *remote-agnostic*: ``remote.fs`` is whatever fsspec
    # implementation matches the active remote's URL scheme
    # (``s3fs.S3FileSystem``, ``gcsfs.GCSFileSystem``,
    # ``adlfs.AzureBlobFileSystem``, the GDrive wrapper,
    # ``HTTPFileSystem``, ``SFTPFileSystem``, ``LocalFileSystem``, ...).
    # All of them implement ``get_file(src, dst)`` with the same
    # contract.  The active remote name is resolved at call time from
    # ``.dvc/config``'s ``[core] remote =`` setting -- no S3-specific
    # assumptions.  Adding a new DVC remote requires only that its
    # fsspec implementation honour ``get_file()``, which is the standard
    # fsspec contract.
    try:
        remote = DVCFS.repo.cloud.get_remote(name=DVCFS.repo.config["core"].get("remote"))
        fs = remote.fs
        # Try DVC 2.x layout first (where most LSMS blobs live), then
        # DVC 3.x layout as fallback.  ``get_file`` fails fast with a
        # FileNotFoundError if the source isn't there, which is cheaper
        # than a separate HEAD-style ``exists()`` probe (each HEAD on
        # this Lustre+S3 setup is ~1s).
        src_candidates = [
            f"{remote.path}/{md5[:2]}/{md5[2:]}",                 # DVC 2.x
            f"{remote.path}/files/md5/{md5[:2]}/{md5[2:]}",       # DVC 3.x
        ]
        # Atomic write via tempfile + rename.  PID-suffixed temp name
        # avoids collisions if two processes happen to fetch the same
        # blob concurrently (rare in practice; each contender wants a
        # different blob).
        dst = cache_layouts[0]
        try:
            dst.parent.mkdir(parents=True, exist_ok=True)
        except OSError as error:
            if _metadata_on_local_write_denied and _local_cache_write_denied(error):
                available = _remote_md5_available(fs, src_candidates)
                if available and _fast_probe is not None:
                    _fast_probe.clear()
                return available
            raise
        if _fast_probe is not None:
            fs = _fast_window_select(_fast_probe, remote, fs)
            if _fast_probe.suppressed:
                return False
        tmp = dst.with_suffix(dst.suffix + f".tmp.{os.getpid()}")
        for src in src_candidates:
            operation = 'fetch'
            try:
                if _fast_probe is None:
                    _get_file_with_retry(fs, src, str(tmp))
                else:
                    _get_file_with_retry(fs, src, str(tmp), _fast_probe=_fast_probe)
                if _fast_probe is not None:
                    _fast_probe.clear()
                operation = 'rename'
                tmp.rename(dst)
                return
            except FileNotFoundError:
                continue  # wrong layout -- try the other one
            except Exception as error:  # noqa: BLE001
                # Transient retries exhausted, or a non-transient remote / disk
                # error (incl. aiohttp ClientPayloadError, not an OSError).
                # Clean up any partial temp and fall through to the streaming
                # fallback at the call site -- this function swallows by design.
                try:
                    tmp.unlink()
                except OSError:
                    pass
                if (_metadata_on_local_write_denied
                        and _local_cache_write_denied(error, None if operation == 'rename' else tmp)):
                    available = _remote_md5_available(fs, src_candidates)
                    if available and _fast_probe is not None:
                        _fast_probe.clear()
                    return available
                continue
        if _fast_probe is not None:
            _fast_window_publish(_fast_probe)
        # Both layouts missed -- the blob is genuinely not on the
        # remote.  Fall through to streaming fallback at the call site.
        try:
            tmp.unlink()
        except OSError:
            pass
    except (OSError, ValueError, KeyError, RuntimeError, AttributeError):
        # Best-effort fetch.  Any remote / config / sidecar failure
        # falls through to ``DVCFS.open`` streaming fallback at the
        # call site.
        pass


def _dvc_cache_path(fn, *, _require_md5: bool = False) -> "Path | None":
    """Resolve a DVC-tracked path to its on-disk cache file, if cached.

    Mirrors ``_ensure_dvc_pulled``'s sidecar-parsing logic but without
    side effects: parses the ``.dvc`` sidecar for ``fn``, computes the
    expected cache layouts (DVC 2.x flat + DVC 3.x ``files/md5/``), and
    returns the first one that exists.  Returns ``None`` if no sidecar
    is found or no cache layout is populated.

    Used by ``get_dataframe`` to bypass ``DVCFS.open()`` once the cache
    has been populated -- ``DVCFS.open()`` walks the DVC sidecar tree
    on every call (~10-20s on Lustre per file), but a direct
    ``open(cache_path, 'rb')`` is microseconds.
    """
    try:
        fn_path = Path(fn)
        candidates = []
        if fn_path.is_absolute():
            candidates.append(fn_path)
        else:
            candidates.append((Path.cwd() / fn_path).resolve())
            candidates.append((_COUNTRIES_DIR / fn_path).resolve())

        abs_path = None
        for c in candidates:
            if (c.parent / f"{c.name}.dvc").exists():
                abs_path = c
                break
        if abs_path is None:
            return None

        sidecar = abs_path.parent / f"{abs_path.name}.dvc"
        with sidecar.open(encoding="utf-8") as fh:
            md5 = yaml.safe_load(fh)["outs"][0]["md5"]
        if _require_md5 and (not isinstance(md5, str)
                             or re.fullmatch('[0-9a-f]{32}', md5) is None):
            return None
        for layout in (
            _DVC_CACHE_DIR / md5[:2] / md5[2:],                 # DVC 2.x
            _DVC_CACHE_DIR / "files" / "md5" / md5[:2] / md5[2:], # DVC 3.x
        ):
            if layout.exists():
                return layout
        return None
    except (OSError, yaml.YAMLError, KeyError, IndexError, TypeError):
        return None


def source_tier(path: str | Path) -> str | None:
    """Where ``get_dataframe`` would find the source at absolute ``path``,
    WITHOUT reading it: ``"dvc"`` (a ``.dvc`` sidecar sits beside it -- checked
    first, because ``get_dataframe`` refuses a workspace copy of a tracked
    file), ``"local"`` (an untracked file on disk), or ``None`` (neither; only
    the World Bank download is left).

    Two ``stat`` calls.  GH #675 uses it to tell a ``dfs:`` sub-df whose
    ``file:`` names no source at all -- a CONFIG bug -- from one whose source
    exists but could not be fetched.
    """
    p = Path(path)
    try:
        if (p.parent / f"{p.name}.dvc").exists():
            return "dvc"
        if p.is_file():
            return "local"
    except OSError:
        pass
    return None


def source_fetchable_fast(path: str | Path, *, _outcome=None) -> bool:
    """Can the source at absolute ``path`` be read from the FAST tiers -- an
    untracked local file, or the DVC sidecar plus its L1 blob (fetched into the
    blob cache under ``data_root()`` if absent, by ``_ensure_dvc_pulled``)?
    After positively local cache-write EACCES/EROFS only, metadata existence on
    either configured remote md5 key is also availability evidence. This does
    not parse the source or prove a later rebuild will decode it successfully.

    Deliberately NOT the full ``get_dataframe`` chain: no ``DVCFS.open``
    streaming fallback (a sidecar-tree walk) and no World Bank download.  This
    is the GH #675 heal probe, run on a warm read once per degraded source per
    process; through ``get_dataframe`` an unfetchable source cost 47-64 s
    there (the WB fall-through).  Writes nothing into ``countries_root()``
    (GH #831): the only possible write is the blob into ``_DVC_CACHE_DIR``,
    exactly what a build's own read would do.  Does not parse the file.
    """
    tier = source_tier(path)
    if tier == "local":
        return True
    if tier == "dvc":
        outcome = _outcome if _outcome is not None else _FAST_PROBE_OUTCOME.get()
        if outcome is None:
            outcome = _FastProbeOutcome()
        token = _FAST_PROBE_OUTCOME.set(outcome)
        try:
            availability = _ensure_dvc_pulled(path, _metadata_on_local_write_denied=True)
        finally:
            _FAST_PROBE_OUTCOME.reset(token)
        if availability is not None:
            return availability
        return _dvc_cache_path(path) is not None
    return False


def _gc_stale_dvc_lock() -> None:
    """Best-effort cleanup of orphaned ``.dvc/tmp/*lock*`` files.

    DVC's HardlinkLock (``core.hardlink_lock = true``) leaves a hardlink
    pair behind when its holder dies -- the canonical ``lock`` file plus
    one or more md5-named ``.lock`` claim files, all sharing one inode
    with ``Links: 2``.  flufl.lock encodes a 365-day "lifetime" in the
    file's mtime, so the orphan is treated as held until 2027-something
    and every subsequent acquire fails.

    On Lustre, the default zc.lockfile (used when ``hardlink_lock`` is
    off) also fails to acquire when a stale flufl-format lockfile is
    present -- the open() succeeds but fcntl.lockf returns EAGAIN even
    though no process holds an fd into the file.  Recovery without this
    helper requires a manual ``find .dvc/tmp/ -name '*lock*' -delete``.

    This GC removes any file under ``.dvc/tmp/`` matching ``*lock*``
    that:
      1. Has mtime more than 1 day in the future (sentinel for the
         365-day flufl lifetime), AND
      2. Has no process holding an open fd into it (probed via
         ``/proc/*/fd/*``; on platforms without procfs, skipped --
         on Linux this is reliable).

    Both conditions must hold to avoid GC'ing a lock currently in use
    by a peer process.
    """
    try:
        lock_dir = _COUNTRIES_DIR / ".dvc" / "tmp"
        if not lock_dir.exists():
            return
        candidates = list(lock_dir.glob("*lock*"))
        if not candidates:
            return
        future_mtime_threshold = time.time() + 86400  # 1 day from now
        # Probe /proc/*/fd/ once for the union of inodes we'd consider
        # GC'ing.  An inode in the held-fds set is excluded from GC.
        held_inodes = _proc_held_inodes(candidates)
        for p in candidates:
            try:
                st = p.stat()
            except OSError:
                continue
            if st.st_mtime <= future_mtime_threshold:
                continue  # not a flufl-orphan signature
            if st.st_ino in held_inodes:
                continue  # someone has it open right now
            try:
                p.unlink()
            except OSError:
                pass
    except OSError:
        # Best-effort.  Never let GC failures propagate.
        pass


def _proc_held_inodes(paths) -> set:
    """Return the set of inodes that any process has an open fd into.

    Conservative on failure: returns the FULL set of `paths`' inodes if
    we can't read /proc/, so we err on the side of NOT GC'ing.
    """
    try:
        target_inodes = {p.stat().st_ino for p in paths if p.exists()}
    except OSError:
        return set()
    if not target_inodes:
        return set()
    proc = Path("/proc")
    if not proc.exists():
        # No procfs (e.g. macOS).  Conservative: claim all inodes are held.
        return target_inodes
    held = set()
    for pid_dir in proc.iterdir():
        if not pid_dir.name.isdigit():
            continue
        fd_dir = pid_dir / "fd"
        try:
            for fd in fd_dir.iterdir():
                try:
                    target = os.readlink(fd)
                    st = os.stat(target)
                    if st.st_ino in target_inodes:
                        held.add(st.st_ino)
                except (OSError, FileNotFoundError):
                    continue
        except (OSError, PermissionError):
            continue  # skip processes we can't read
    return held


def _warm_dvc_cache_for_feature(country, feature: str, wave: str | None = None) -> None:
    """Pre-warm the DVC blob cache for source files declared in
    ``data_info.yml`` for the requested feature.

    Pre-fetches each missing blob via direct S3 download (the same
    bypass used by ``_ensure_dvc_pulled`` -- see that function's
    cache-miss path for the rationale).  Each download costs ~0.1s
    after the S3 client is warmed; for typical features this means
    a handful of source files per wave fetched in a fraction of a
    second total, vs the ~95s ``Repo.fetch`` would take.

    Scope:
      - Walks each wave's ``data_info.yml`` for the feature's ``file:``
        entries (top-level and nested under ``dfs:``).
      - Skips files that are not DVC-tracked (no sister ``.dvc`` sidecar).
      - Skips files whose blob is already in the cache.
      - If ``wave`` is given, only that wave is warmed.

    Limitations:
      - Script-path (``materialize: make`` / ``!make``) features have
        their source-file declarations in Python strings inside the
        wave script, NOT in ``data_info.yml``.  Those features are not
        covered by this helper; ``_ensure_dvc_pulled`` handles them
        per-call (still cheaply, since the bypass eliminates the
        contention regardless).  Once script-path features grow YAML
        input declarations, this helper can be extended to read them.

    Best-effort:
      - All exceptions are swallowed.  A pre-warm failure must not
        block the actual ``make`` invocation; the per-process call
        path in ``_ensure_dvc_pulled`` is the safety net.
    """
    try:
        if wave is not None:
            wave_names = [wave]
        else:
            wave_names = list(country.waves)

        # Collect (md5, dst_cache_path) pairs for every uncached, DVC-
        # tracked source file the feature declares across the requested
        # waves.
        targets: list[tuple[str, Path]] = []
        seen_md5: set[str] = set()
        for w in wave_names:
            try:
                wave_obj = country[w]
            except (KeyError, AttributeError):
                continue
            di_path = wave_obj.file_path / "_" / "data_info.yml"
            if not di_path.exists():
                continue
            try:
                data_info = yaml.safe_load(di_path.read_text(encoding="utf-8"))
            except (OSError, yaml.YAMLError):
                continue
            if not isinstance(data_info, dict):
                continue
            block = data_info.get(feature)
            if not block:
                continue
            for fn in _collect_file_paths_from_block(block):
                # Match the YAML loader and Wave._input_hash (ledger1602§2),
                # using the actual Wave's mapped physical folder.
                abs_path = Path(os.path.normpath(wave_obj.file_path / "Data" / fn))
                sidecar = abs_path.with_name(abs_path.name + ".dvc")
                if not sidecar.exists():
                    continue  # untracked source — no DVC fetch needed
                try:
                    md5 = yaml.safe_load(sidecar.read_text(encoding="utf-8"))["outs"][0]["md5"]
                except (KeyError, IndexError, TypeError, OSError, yaml.YAMLError):
                    continue
                if md5 in seen_md5:
                    continue
                seen_md5.add(md5)
                # DVC 2.x layout is the canonical destination for our
                # cache (see ``_ensure_dvc_pulled``'s comment block).
                dst = _DVC_CACHE_DIR / md5[:2] / md5[2:]
                if dst.exists() or (_DVC_CACHE_DIR / "files/md5" / md5[:2] / md5[2:]).exists():
                    continue  # already cached
                targets.append((md5, dst))

        if not targets:
            return

        # Resolve the active DVC remote once; reuse across all blobs.
        # Remote-agnostic -- ``remote.fs`` is whatever fsspec backend
        # the active remote uses (S3, GCS, Azure, HTTP, SSH, ...).
        try:
            remote = DVCFS.repo.cloud.get_remote(name=DVCFS.repo.config["core"].get("remote"))
            fs = remote.fs
            remote_path = remote.path
        except (OSError, KeyError, AttributeError, RuntimeError):
            return  # remote unreachable; fall back to per-call path

        for md5, dst in targets:
            dst.parent.mkdir(parents=True, exist_ok=True)
            tmp = dst.with_suffix(dst.suffix + f".tmp.{os.getpid()}")
            for src in (
                f"{remote_path}/{md5[:2]}/{md5[2:]}",                  # DVC 2.x
                f"{remote_path}/files/md5/{md5[:2]}/{md5[2:]}",        # DVC 3.x
            ):
                try:
                    fs.get_file(src, str(tmp))
                    tmp.rename(dst)
                    break
                except FileNotFoundError:
                    continue
                except OSError:
                    try:
                        tmp.unlink()
                    except OSError:
                        pass
                    continue
            else:
                # Both layouts missed for this blob; clean tmp if any.
                try:
                    tmp.unlink()
                except OSError:
                    pass
    except DVCMetadataCompatibilityError:
        raise
    except Exception:
        # Last-ditch swallow: never let pre-warm break a build.
        pass


def _collect_file_paths_from_block(block):
    """Walk a data_info.yml feature block and yield every ``file:`` value
    encountered, including those nested in ``dfs:`` sub-blocks.

    A list member may override variables for one source. Match
    ``Wave.column_mapping``: the first mapping key is the consumed path;
    the override payload contains variables, not further declarations. Names
    listed in ``dfs`` designate sibling subframes even when they happen to
    spell ``file``, ``idxvars`` or ``myvars``.
    """
    if isinstance(block, dict):
        names = block.get("dfs")
        subframes = names if isinstance(names, (list, dict)) else ()
        f = block.get("file") if "file" not in subframes else None
        if isinstance(f, str):
            yield f
        elif isinstance(f, list):
            for x in f:
                if isinstance(x, str):
                    yield x
                elif isinstance(x, dict) and x:
                    path = next(iter(x))
                    if isinstance(path, str):
                        yield path
        for key, value in block.items():
            if key in subframes or key not in {"file", "idxvars", "myvars"}:
                yield from _collect_file_paths_from_block(value)
    elif isinstance(block, list):
        for item in block:
            yield from _collect_file_paths_from_block(item)


def _is_polluted_workspace_copy(fn) -> bool:
    """True if *fn* exists on disk AND has a sister ``.dvc`` sidecar.

    A workspace copy of a DVC-tracked file is pollution from a checkout
    side effect (e.g., ``dvc pull`` from the package tree, or a third-
    party tool that did the equivalent).  The DVC cache (under
    ``data_root()``) is the canonical location for tracked data; the
    package tree is for code and ``.dvc`` sidecars only.

    This helper is used by ``local_file`` inside ``get_dataframe`` to
    refuse the workspace copy and force the read through the DVC cache
    path instead.

    A file *without* a sister sidecar is **not** pollution -- it could
    be freshly downloaded new data being prepped for ``dvc add``,
    scratch data the user supplied directly, output from the
    WB-fallback auto-add path in ``data_access.get_data_file``, or any
    other legitimate non-tracked use.  Returns False in all of those
    cases.  (Whether ``get_dataframe`` may READ such a file when it sits
    inside ``countries_root()`` is a separate policy, GH #831 -- see
    :func:`_refuse_intree_source`.)
    """
    try:
        p = Path(fn).resolve()
        sidecar = p.parent / f"{p.name}.dvc"
        return sidecar.exists()
    except (OSError, ValueError):
        # Path-resolution failure (loop, permission denied) -> not pollution.
        # TypeError / AttributeError signal a programmer bug and propagate.
        return False


# Sidecar-less sources inside the config tree (GH #831).
#
# ``countries_root()`` holds reviewed config; raw data lives in the DVC cache
# under ``data_root()``.  A raw file sitting in the config tree WITHOUT a
# ``.dvc`` sidecar used to be served by ``get_dataframe`` at step one of its
# local -> DVC -> WB chain -- so a stray copy (433 of them, 1.31 GB, before the
# GH #917 write-side fix) silently shadowed the DVC blob, and nothing said so.
# Ruling (@ligon, 2026-10-18), option (b): REFUSE it unless the caller opts
# in.  Two opt-ins, both explicit:
#
# * the acquisition flow -- ``data_access.add_wave`` / ``populate_and_push``,
#   which extract into the config tree on purpose and then ``dvc add`` what
#   landed -- runs inside :func:`allow_intree_sources`;
# * ``LSMS_ALLOW_INTREE_SOURCES=1`` (also ``true`` / ``yes``), for a maintainer
#   reading freshly prepared data before ``dvc add``.
#
# Exempt by construction, exactly as ``cli._intree_source_files`` classifies:
# anything under a ``_/`` component (config by definition -- the tracked
# lookup tables, e.g. ``Uganda/_/fct_usda.csv``), and anything outside the
# config tree (scratch files, tmp dirs, the ``data_root()`` cache).  A file
# WITH a sidecar never reaches this check: ``local_file`` refuses that
# workspace copy and reads the DVC blob instead.  Measured on a clean clone:
# no file is refused (the only sidecar-less, non-``_/`` data-like files are
# two tracked ``GhanaAHIES/2023/Documentation/*.tsv`` that nothing reads).
_ALLOW_INTREE_SOURCES = contextvars.ContextVar('lsms_allow_intree_sources',
                                               default=False)


class InTreeSourceError(RuntimeError):
    """``get_dataframe`` refused a sidecar-less source inside the config tree
    (GH #831).  Not a ``FileNotFoundError``: the file IS there, and a build
    must stop and say so rather than degrade as if it were unavailable."""


@contextmanager
def allow_intree_sources():
    """Let ``get_dataframe`` read sidecar-less sources inside
    ``countries_root()`` for the duration (GH #831).  The acquisition flow's
    opt-in; ``LSMS_ALLOW_INTREE_SOURCES=1`` is the session-wide one."""
    token = _ALLOW_INTREE_SOURCES.set(True)
    try:
        yield
    finally:
        _ALLOW_INTREE_SOURCES.reset(token)


def _intree_sources_allowed() -> bool:
    if _ALLOW_INTREE_SOURCES.get():
        return True
    flag = os.environ.get('LSMS_ALLOW_INTREE_SOURCES', '')
    return flag.strip().lower() in {'1', 'true', 'yes'}


def _refuse_intree_source(fn) -> None:
    """Raise :class:`InTreeSourceError` if *fn* is an existing file inside
    the config tree, outside any ``_/`` directory, with no ``.dvc`` sidecar
    -- unless the caller opted in (see the block comment above)."""
    try:
        p = Path(fn).resolve()
        if not p.is_file() or (p.parent / f"{p.name}.dvc").exists():
            return
        rel = None
        for root in dict.fromkeys((countries_root(), _COUNTRIES_DIR)):
            try:
                rel = p.relative_to(Path(root).resolve())
                break
            except ValueError:
                continue
    except OSError:
        return
    if rel is None or '_' in rel.parts[:-1] or _intree_sources_allowed():
        return
    raise InTreeSourceError(
        f"{p} is a raw source inside the config tree ({countries_root()}) with "
        f"no .dvc sidecar, so it is not the DVC-tracked file and would shadow "
        f"the DVC blob (GH #831).  If it is new data awaiting `dvc add`, opt in "
        f"with LSMS_ALLOW_INTREE_SOURCES=1 (or read it inside "
        f"lsms_library.local_tools.allow_intree_sources()); if it is a stray "
        f"copy, delete it (`lsms-library cache clear` lists them).")


def _to_numeric(x,coerce=False):
    try:
        if coerce:
            return pd.to_numeric(x,errors='coerce')
        else:
            return pd.to_numeric(x)
    except (ValueError,TypeError):
        return x
    
@lru_cache(maxsize=3)
def _resolve_data_path(fn: str, stack_depth: int = 2) -> str:
    """Rewrite a relative path to land under data_root when appropriate.

    Handles three patterns:
      - ``../var/foo.parquet`` from country-level scripts (Uganda/_/)
      - bare ``foo.parquet`` from wave-level scripts (Uganda/2005-06/_/)
      - ``../2005-06/_/foo.parquet`` cross-wave refs from country-level scripts

    Always active so that data is always written outside the package tree.
    """
    fn_str = str(fn)
    p = Path(fn_str)

    # Only rewrite relative paths
    if p.is_absolute():
        return fn_str

    try:
        caller_file = Path(inspect.stack()[stack_depth].filename).resolve()
        rel = caller_file.relative_to(countries_root())
    except (IndexError, ValueError, TypeError):
        return fn_str

    parts = rel.parts  # e.g. ('Uganda', '_', 'food_acquired.py')
                        #   or ('Uganda', '2005-06', '_', 'shocks.py')
    if len(parts) < 2:
        return fn_str

    country = parts[0]

    # Pattern 1: ../var/foo.parquet  (country-level script)
    if fn_str.startswith("../var/"):
        name = fn_str[len("../var/"):]
        resolved = data_root(country) / "var" / name
        resolved.parent.mkdir(parents=True, exist_ok=True)
        return str(resolved)

    # Pattern 2: bare filename from a wave-level script
    if len(parts) >= 3 and parts[1] != "_" and "/" not in fn_str:
        wave = parts[1]
        resolved = data_root(country) / wave / "_" / fn_str
        resolved.parent.mkdir(parents=True, exist_ok=True)
        return str(resolved)

    # Pattern 3: ../{wave}/_/foo.parquet  (country-level script referencing wave output)
    # Used by country-level food_acquired.py scripts that concat wave-level parquets.
    m = re.match(r"^\.\./([^/]+)/_/(.+)$", fn_str)
    if m and parts[1] == "_":  # caller is a country-level script
        wave, name = m.group(1), m.group(2)
        resolved = data_root(country) / wave / "_" / name
        resolved.parent.mkdir(parents=True, exist_ok=True)
        return str(resolved)

    return fn_str


def _try_get_data_file(fn: str | Path) -> Path | None:
    """Try to obtain *fn* via :func:`data_access.get_data_file`.

    Translates the various path forms used by :func:`get_dataframe`
    into a path relative to the countries directory (which is what
    ``get_data_file`` expects).

    Returns the local ``Path`` on success, or ``None``.
    """
    try:
        from .data_access import get_data_file
    except ImportError:
        # data_access import-time failure (missing optional dep) -> caller
        # falls back to other paths.
        return None

    p = Path(fn)
    # Already relative to countries dir (e.g. "Uganda/2013-14/Data/GSEC1.dta")
    if not p.is_absolute():
        rel = p
    else:
        # Absolute path — try to strip the countries prefix
        try:
            rel = p.relative_to(_COUNTRIES_DIR)
        except ValueError:
            return None

    return get_data_file(rel)


# ---------------------------------------------------------------------------
# ``.DAT`` / ``.DCT`` -- LSMS 1980s/90s ASCII extracts
# ---------------------------------------------------------------------------
#
# The oldest surveys in the corpus (Côte d'Ivoire CILSS 1985-89, Ghana GLSS1/2,
# Nicaragua EMNV 2001) ship each table as a pair: a ``.DAT`` payload and a
# ``.DCT`` "data dictionary" in the Stata ``infile dictionary`` idiom --
#
#     dictionary
#     parmfile=ascii
#     variables
#          1     12 R NO_CLST
#         14     12 R CLUST
#         ...
#     endvars
#
# i.e. ``start-column  width  type  name``, describing a FIXED-WIDTH layout.
#
# *** The shipped .DAT files do not use that layout. ***  They are
# comma-delimited with a header row.  A ``read_fwf(colspecs=...)`` built from
# the dictionary "succeeds" and returns a frame of exactly the right shape
# whose contents are shredded comma-strings and an all-NaN numeric tail --
# silently, raising nothing.  That trap is recorded in
# ``countries/GhanaLSS/_/CONTENTS.org`` ("GLSS1/GLSS2 .DAT files are
# COMMA-SEPARATED WITH A HEADER ROW, not fixed-width") and was found by the
# settlement-threshold sweep, PR #704.
#
# So the dictionary cannot be trusted about *layout*.  It is authoritative
# about the *variable list*, and that is what makes the layout decidable:
# ``_detect_dat_layout`` below tests the file against the dictionary rather
# than guessing from the bytes alone.  The reason to route these files
# through the dictionary at all, rather than leaving them to the bare
# ``read_csv`` in the fallback chain, is that a bare ``read_csv`` has the
# mirror-image failure: on a genuinely fixed-width file it returns a single
# column of whole lines, equally silently.
_DCT_VAR_RE = re.compile(r'^\s*(\d+)\s+(\d+)\s+(\S+)\s+(\S+)\s*$')

#: Field value meaning "missing" in a Stata ASCII export.  Matched against
#: the *whole* field, so ``2.5`` is untouched.
_DAT_NA_VALUES = ['.']


class DatLayoutError(ValueError):
    """A ``.DAT``/``.DCT`` pair whose layout could not be established.

    Raised rather than guessed at: both candidate parses (fixed-width and
    comma-delimited) fail silently on the wrong file, returning a
    plausibly-shaped frame full of garbage.
    """


class ParquetFormatError(ValueError):
    """A ``.parquet``-suffixed file that is not a readable Parquet file (GH #1070).

    Raised by ``get_dataframe`` rather than handing the file to the text
    readers, as a ``.dta`` without a Stata header already is: ``read_csv``
    turned a garbage cache parquet into an empty frame and a text one into
    rows, which ``assume_cache_fresh`` then served as the table.  A
    ``ValueError``, deliberately NOT a ``pyarrow`` ``ArrowInvalid``: whether a
    cache gate rebuilds or raises on a corrupt parquet is GH #1071's decision,
    so no ``except ArrowInvalid`` handler is silently widened to catch it.
    """


def _parse_dct(text: str) -> "tuple[list[str], list[tuple[int, int]]] | None":
    """Parse an LSMS ``.DCT`` ASCII data dictionary.

    Returns ``(names, colspecs)`` where ``colspecs`` is the pandas
    half-open 0-based ``[(start, end), ...]`` form, or ``None`` if *text*
    is not a dictionary we recognise.

    Only lines between ``variables`` and ``endvars`` are considered, and
    every one of them must parse -- a dictionary we only half-understand
    is not a dictionary we may act on.
    """
    names: list[str] = []
    colspecs: list[tuple[int, int]] = []
    in_vars = False
    saw_block = False
    for line in text.splitlines():
        stripped = line.strip()
        if stripped == 'variables':
            in_vars = True
            saw_block = True
            continue
        if stripped == 'endvars':
            in_vars = False
            continue
        if not in_vars or not stripped:
            continue
        m = _DCT_VAR_RE.match(line)
        if m is None:
            return None          # unrecognised grammar -> not our dictionary
        start, width = int(m.group(1)), int(m.group(2))
        if start < 1 or width < 1:
            return None
        names.append(m.group(4))
        colspecs.append((start - 1, start - 1 + width))
    if not saw_block or not names:
        return None
    return names, colspecs


def _dct_path_for(fn: str | Path) -> "tuple[Path, tuple[str, ...]] | None":
    """``(path, suffixes-to-try)`` for the sibling ``.DCT`` of a ``.DAT``.

    Purely lexical -- no I/O -- so every non-``.DAT`` read pays a single
    string compare.  Case variants are tried in a deterministic order,
    the payload's own suffix case first.
    """
    p = Path(fn)
    if p.suffix.lower() != '.dat':
        return None
    order = ('.DCT', '.dct') if p.suffix.isupper() else ('.dct', '.DCT')
    return p, order


def _read_sidecar_bytes(fn: str | Path) -> "bytes | None":
    """Raw bytes of a non-tabular sidecar, or ``None`` if unreachable.

    Deliberately narrower than ``get_dataframe``'s chain: a local file,
    else the DVC blob cache (sidecar md5 -> direct S3 on a miss).  It
    stops there rather than falling through to ``DVCFS.open`` or the WB
    NADA download, because this runs *speculatively* on every ``.DAT``
    read, including ones with no dictionary at all.  ``DVCFS.open`` walks
    the ``.dvc`` sidecar tree (~10-20s on Lustre per call, see
    ``get_dataframe``) and the NADA path is a network round trip; paying
    either to discover a file's absence would be a serious regression.
    Unreachable simply means the caller keeps its old behaviour.
    """
    p = Path(fn)
    for cand in ([p] if p.is_absolute() else [p, _COUNTRIES_DIR / p]):
        try:
            if cand.is_file() and not _is_polluted_workspace_copy(cand):
                return cand.read_bytes()
        except OSError:
            continue
    try:
        _ensure_dvc_pulled(fn)
        cache_path = _dvc_cache_path(fn)
        if cache_path is not None:
            return cache_path.read_bytes()
    except OSError:
        pass
    return None


def _load_dct_for(fn: str | Path) -> "tuple[list[str], list[tuple[int, int]]] | None":
    """Locate and parse the ``.DCT`` dictionary belonging to ``.DAT`` *fn*.

    Returns ``None`` -- leaving the caller on the untouched legacy reader
    chain -- when *fn* is not a ``.DAT``, when no sibling dictionary can be
    reached, or when the dictionary's grammar is unrecognised.  Only a
    dictionary we fully parsed licenses the dictionary-driven read.
    """
    found = _dct_path_for(fn)
    if found is None:
        return None
    p, suffixes = found
    for suffix in suffixes:
        raw = _read_sidecar_bytes(p.with_suffix(suffix))
        if raw is None:
            continue
        for enc in ('utf-8', 'latin-1'):
            try:
                text = raw.decode(enc)
            except UnicodeDecodeError:
                continue
            parsed = _parse_dct(text)
            if parsed is not None:
                return parsed
            break
    return None


def _detect_dat_layout(lines: list[str], names: list[str],
                       colspecs: list[tuple[int, int]], *, dos_eof: bool = False) -> str:
    """Decide how a ``.DAT`` payload is laid out, given its dictionary.

    *lines* is a sample of the file's non-empty lines (first line first).
    Returns one of ``'csv-header'``, ``'fixed'``, ``'csv-noheader'``, or
    ``'unknown'``. When ``dos_eof`` indicates that the terminal marker was
    removed, a previously refused sample may look headerless. Check the
    exact CSV fields on the first nonblank line against all names.

    The three tests, in order, and why none of them can misfire:

    ``csv-header``
        Line 1 comma-splits into *exactly* the dictionary's variable names,
        in order (case-insensitively).  A fixed-width file's line 1 is a
        data record; for it to comma-split into its own dictionary's name
        list it would have to literally contain that list -- at which point
        it *is* a header row.

    ``fixed``
        Every sampled line fits inside the declared record, and every
        column the dictionary leaves *between* fields is blank wherever the
        line reaches it.  Comma-delimited numeric payloads carry no spaces,
        so a comma-delimited line fails this on its first inter-field
        column.  (Where the dictionary declares contiguous fields there are
        no gap columns and this rests on the length test alone.)

    ``csv-noheader``
        Every sampled line comma-splits into exactly ``len(names)`` fields
        and the fixed-width test already failed.

    A fixed-width file that happens to carry commas *inside a text field*
    is the case worth stating plainly: it fails ``csv-header`` (its first
    record is not the name list), passes ``fixed`` (the commas sit inside
    declared fields, so the gap columns are still blank), and never
    reaches ``csv-noheader``.  It is read fixed-width, which is correct.
    Had its comma count coincidentally equalled ``len(names) - 1``, the
    earlier ``fixed`` verdict still wins.
    """
    if not lines:
        return 'unknown'

    if dos_eof:
        try:
            fields = next(csv.reader([lines[0]], strict=True))
        except csv.Error:
            return 'unknown'
    else:
        fields = [tok.strip() for tok in lines[0].split(',')]
    declared = [n.upper() for n in names]
    if dos_eof and len(set(declared)) != len(declared):
        return 'unknown'
    header = [field.upper() for field in fields]
    if header == declared:
        return 'csv-header'
    # A partial, reordered or padded name list cannot license a data row.
    if dos_eof and any(field.strip() in declared for field in header):
        return 'unknown'

    reclen = max(end for _, end in colspecs)
    last_start = max(start for start, _ in colspecs)
    gap_cols = sorted(set(range(reclen)) -
                      {c for start, end in colspecs for c in range(start, end)})
    lengths = [len(line.rstrip('\r\n')) for line in lines]
    fits = all(n <= reclen for n in lengths)
    reaches = max(lengths) > last_start
    gaps_blank = all(line[c] == ' '
                     for line in lines
                     for c in gap_cols if c < len(line))
    if fits and reaches and gaps_blank:
        return 'fixed'

    # Counting commas cannot establish the width of a quoted first row.
    if dos_eof and '"' in lines[0]:
        return 'unknown'
    if all(len(line.split(',')) == len(names) for line in lines):
        return 'csv-noheader'

    return 'unknown'


def _dat_dos_tail(tail: bytes, encoding: str | None) -> bool:
    """A line break and a single-byte SUB, even under an explicit encoding."""
    if tail not in (b'\r\x1a', b'\n\x1a'):
        return False
    if not encoding:
        return True
    try:
        # In UTF-16LE these two bytes can be one ordinary character.
        return tail.decode(encoding) in ('\r\x1a', '\n\x1a')
    except (LookupError, UnicodeError):
        return False


def _dat_record_bytes(raw: bytes, encoding: str | None) -> bytes:
    """Omit only a unique standalone SUB at physical EOF (GH #2053)."""
    if _dat_dos_tail(raw[-2:], encoding) and raw.count(b'\x1a') == 1:
        records = raw[:-1]
        # Ignore a UTF-8 signature only for the blank check. Other encodings
        # can interpret the same bytes as field data.
        content = records
        if not encoding or codecs.lookup(encoding).name in ('utf-8', 'utf-8-sig'):
            content = records.removeprefix(codecs.BOM_UTF8)
        if not content.isspace():
            return records
    return raw


def _dat_csv_input(stream, encoding: str | None):
    """Probe two bytes so unmarked DATs still stream directly to pandas."""
    try:
        stream.seek(-2, os.SEEK_END)
        tail = stream.read(2)
    except (OSError, ValueError, TypeError, NotImplementedError):
        # Short file or a stream that supports rewinding but no end seek.
        return stream
    finally:
        stream.seek(0)
    if not _dat_dos_tail(tail, encoding):
        return stream
    return io.BytesIO(_dat_record_bytes(stream.read(), encoding))


def _read_dat_with_dct(raw: bytes, names: list[str],
                       colspecs: list[tuple[int, int]],
                       fn: str | Path,
                       encoding: str | None = None,
                       sample: int = 50) -> pd.DataFrame:
    """Read a ``.DAT`` payload using its ``.DCT`` dictionary.

    Detects the layout (see :func:`_detect_dat_layout`) and parses
    accordingly, honouring the Stata ASCII missing-value marker ``.`` in
    every mode -- without which a numeric column holding a single missing
    value ships as a ``str`` column of digit-strings and dots.

    Raises :class:`DatLayoutError` when the layout cannot be established.
    """
    size = len(raw)
    raw = _dat_record_bytes(raw, encoding)
    dos_eof = len(raw) < size
    for enc in ([encoding] if encoding else []) + ['utf-8', 'latin-1']:
        try:
            # A signature at byte zero must not hide a dictionary name
            # when removal of SUB makes a new layout possible (GH #2053).
            if (dos_eof and raw.startswith(codecs.BOM_UTF8)
                    and codecs.lookup(enc).name == 'utf-8'):
                enc = 'utf-8-sig'
            text = raw.decode(enc)
            break
        except (UnicodeDecodeError, LookupError):
            continue
    else:
        raise DatLayoutError(f"{fn}: could not decode as text")

    lines = [ln for ln in text.splitlines() if ln.strip()][:sample]
    layout = _detect_dat_layout(lines, names, colspecs, dos_eof=dos_eof)

    if dos_eof and layout in ('csv-header', 'csv-noheader'):
        # After removing SUB we may recognize a CSV that previously failed
        # layout detection. pandas can turn extra fields into an implicit
        # index or pad a short row. Check every logical record, including
        # those beyond the sample, before allowing that new interpretation.
        records = io.StringIO(text, newline='')
        start = 0
        try:
            for row in csv.reader(records, strict=True):
                end = records.tell()
                # A quoted empty value is a field. Only actual blank lines
                # can be skipped, as in pandas' default CSV reader.
                if len(row) != len(names) and text[start:end].strip(' \t\r\n'):
                    raise DatLayoutError(
                        f"{fn}: CSV record width differs from its .DCT")
                start = end
        except csv.Error:
            raise DatLayoutError(f"{fn}: malformed CSV record in .DAT") from None

    # ``low_memory=False`` is not an optimisation here, it is a correctness
    # requirement.  Chunked type inference assigns dtypes per chunk, so a
    # large ``.DAT`` could come back as an *object* column mixing ``int``
    # and ``str`` for the same value -- measured on GhanaLSS 1987-88
    # ``Y12A.DAT``, whose 61 real ``FOODCD`` food codes were reported as
    # 123 distinct values (61 ints + 61 strings + the ``.``).  A groupby on
    # such a column silently splits every key in two.
    if layout == 'csv-header':
        return pd.read_csv(io.StringIO(text), na_values=_DAT_NA_VALUES,
                           low_memory=False)
    if layout == 'csv-noheader':
        return pd.read_csv(io.StringIO(text), header=None, names=names,
                           na_values=_DAT_NA_VALUES, low_memory=False)
    if layout == 'fixed':
        return pd.read_fwf(io.StringIO(text), colspecs=colspecs, names=names,
                           header=None, na_values=_DAT_NA_VALUES)

    reclen = max(end for _, end in colspecs)
    raise DatLayoutError(
        f"{fn}: cannot establish the layout of this .DAT from its .DCT. "
        f"The dictionary declares {len(names)} variables in a "
        f"{reclen}-column fixed-width record, but the payload matches "
        f"neither that record nor a {len(names)}-field comma-delimited "
        f"one (first line has {len(lines[0].split(',')) if lines else 0} "
        f"comma-separated fields and is {len(lines[0]) if lines else 0} "
        f"characters long). Refusing to guess: both candidate parses "
        f"return a plausibly-shaped frame of garbage without raising. "
        f"See the .DAT/.DCT note in local_tools.py and GH #704.")


# ---------------------------------------------------------------------------
# Magic-byte sniffing for the binary readers (GH #699, GH #712)
# ---------------------------------------------------------------------------
#
# ``read_file`` is a fallback chain: each reader is tried on the bytes and a
# failure means "try the next one".  That only works when a reader handed the
# wrong kind of file FAILS, and the Stata reader does not reliably do so.
# ``pandas.io.stata.StataReader`` interprets the first byte of ANY file as a
# Stata release number; a byte in 102..115 -- ``'f'`` .. ``'s'`` -- sends it
# down the old-format header parser, which then reads a garbage variable count
# off the next bytes and dies in whichever way that garbage dictates:
# ``KeyError`` from the type map, ``MemoryError`` allocating nobs x nvar, or
# (if lucky) the ``struct.error`` the ``except`` was written for.  A CSV whose
# header starts ``hhid,`` (``'h'`` = 104) is the measured instance (#712);
# ``region,`` (``'r'`` = 114 is in range too, but the following bytes happen
# to be harmless) reads fine.  Content-dependent, and the exception that
# escapes is not one the chain lists, so the file is unreadable rather than
# falling through to ``read_csv``.
#
# The fix is to SNIFF, not to widen the ``except``: a bare ``except`` would
# turn a genuinely broken ``.dta`` into a silent fall-through to ``read_csv``,
# which is exactly the class of silent mis-read the null-read audit exists to
# catch.  Every binary format in the corpus announces itself in its first
# bytes, so the chain only hands a file to a reader whose format it carries:
#
# * Stata, formats 102..115 (Stata 1 .. 12): byte 0 is the release, byte 1
#   the byte order (1 = HILO, 2 = LOHI; 0 in some format-102 files), byte 2
#   the filetype (always 1), byte 3 "unused".  **Do not test byte 3.**  The
#   spec says it is zero; the corpus says otherwise -- 67 of 4,811 held
#   ``.dta`` blobs (Kyrgyz Republic 41, Timor-Leste 12, Tajikistan 10,
#   India 3, GhanaLSS 1) carry 0x3f..0xff there, and pandas reads every one of
#   them (it discards the byte unread).  Measured 2026-10-14, after a first
#   draft of this sniff that DID test it rejected all 67.  Formats 117+
#   (Stata 13+) are XML-framed and begin with the literal ``<stata_dta>``.
# * SAS Transport (XPORT) V5 begins with an 80-byte library header record
#   whose first 48 bytes are the literal below.  Peru 1990 ships 36 of them
#   (``.SSP``, written by SAS 6.06/6.07 in 1992-93); before #699 the chain
#   had no reader for them at all.  Use ``pandas.read_sas`` -- NOT
#   ``pyreadstat.read_xport``, which on those files returns the right shape
#   with 7 of 10 columns entirely NaN and no exception (see
#   ``null_read_audit``; ``Peru/_/CONTENTS.org`` has the per-file table).
#
# The sniff reads at most ``_SNIFF_BYTES`` and restores the stream position,
# so every read pays one small ``read`` and two ``seek``\ s.

#: Bytes to read when sniffing a file's format.  48 covers the longest magic
#: (the XPORT library header); anything larger is harmless.
_SNIFF_BYTES = 64

#: First 48 bytes of a SAS Transport (XPORT) V5 file.
_XPORT_MAGIC = b'HEADER RECORD*******LIBRARY HEADER RECORD!!!!!!!'

#: Stata 13+ files are XML-framed and open with this tag.
_STATA_XML_MAGIC = b'<stata_dta>'

#: Stata release numbers that use the fixed binary header (Stata 1 .. 12) --
#: the list ``pandas.io.stata.StataReader._read_old_header`` accepts.
_STATA_OLD_RELEASES = frozenset({102, 103, 104, 105, 108, 110, 111, 113, 114, 115})


def _sniff_head(f, n: int = _SNIFF_BYTES) -> bytes:
    """Return the first *n* bytes of *f* without disturbing it.

    *f* is whatever ``read_file`` was handed: a path (``str`` / ``Path``) or
    an open binary stream.  A stream is rewound to offset 0 afterwards, which
    is where every reader in the chain expects to find it.  Anything that
    cannot be sniffed (a non-seekable stream, an unreadable path) yields
    ``b''``, which matches no magic and leaves the chain to behave as before.
    """
    try:
        if isinstance(f, (str, Path)):
            with open(f, 'rb') as fh:
                return fh.read(n)
        f.seek(0)
        head = f.read(n)
        f.seek(0)
        return head
    except (OSError, ValueError, AttributeError, TypeError):
        return b''


def _is_sas_xport(head: bytes) -> bool:
    """True when *head* opens a SAS Transport (XPORT) V5 file."""
    return head.startswith(_XPORT_MAGIC)


def _is_stata_dta(head: bytes) -> bool:
    """True when *head* carries a Stata ``.dta`` header (any release).

    Old format (102..115): ``release, byteorder in {0, 1, 2}, filetype 1``;
    the fourth byte is not examined (see the block comment above).  New
    format (117+): the literal ``<stata_dta>``.  A file failing both is never
    handed to a Stata reader.  Every one of the 4,697 ``.dta`` blobs held
    locally on 2026-10-14 passes; no ``.csv`` / ``.sav`` / ``.dat`` does.
    """
    if head.startswith(_STATA_XML_MAGIC):
        return True
    if len(head) < 3:
        return False
    return (head[0] in _STATA_OLD_RELEASES and head[1] in (0, 1, 2)
            and head[2] == 1)


def _stata_release(head: bytes) -> int | None:
    """The Stata format release a sniffed ``.dta`` head declares, or None.

    Old format: the first byte.  XML format (117+): the digits inside
    ``<release>...</release>``, which sits well inside ``_SNIFF_BYTES``.
    """
    if head.startswith(_STATA_XML_MAGIC):
        m = re.search(rb'<release>(\d+)</release>', head)
        return int(m.group(1)) if m else None
    if head and head[0] in _STATA_OLD_RELEASES:
        return head[0]
    return None


# cp1252 text read as latin-1 (GH #805).
#
# ``pandas.io.stata.StataReader`` decodes every ``.dta`` below format 118 as
# latin-1, with no per-file override on ``get_dataframe``'s path (``from_dta``
# has none).  Many of those files are Windows-1252: the EHCVM-1 2018-19
# ``s01_me_*`` rosters write ``Frere, s<0x9C>ur`` (0x9C is the oe ligature in
# cp1252), and latin-1 serves it as the C1 control U+009C.  latin-1 and cp1252
# agree on every byte outside 0x80-0x9F, so re-decoding a string that carries
# a C1 code point changes that string only, and a file without one is served
# byte-identically.
#
# THE C1 SIGNATURE IS NECESSARY, NOT SUFFICIENT.  Measured over every held
# ``.dta`` (4,911 blobs, 309 carrying a C1 code point in a value label or a
# str column), three other things produce it, and cp1252 is wrong for each:
#
# * A UTF-8 double encoding: UTF-8 bytes read as latin-1, where the C1 code
#   point is a UTF-8 continuation byte -- ``b\xc5\x93uf`` for ``bœuf``
#   (Burkina 2018-19, Cambodia, Nigeria 2023-24, Tajikistan 2009).  Decoding
#   0x93 as a cp1252 curly quote destroys the latin-1 -> UTF-8 round trip the
#   ``_decode_mojibake`` hooks and the mojibake-keyed crosswalks depend on
#   (``Senegal/_/CONTENTS.org``, "the ``u`` crosswalk is keyed on MOJIBAKE").
#   A string whose latin-1 bytes are valid UTF-8 is therefore never a
#   candidate, whatever else is in the file -- and nor is one TRUNCATED
#   mid-sequence by the Stata string width: valid UTF-8 up to an incomplete
#   final sequence, after at least one complete multibyte sequence (Nigeria
#   2018-19 ``sect2_harvestw4`` label ``S2AQ10`` code 6, ``...\xe2\x80\x98O
#   LEVEL\xe2\x80``, which the round trip alone admitted and decoded to
#   ``â€˜O LEVELâ€``).  The broader test "a UTF-8 lead followed by a C1
#   continuation byte, anywhere" was measured and rejected: cp866 lower-case
#   Cyrillic is 0xE0-0xEF and upper-case 0x80-0x9F, so a mixed-case word
#   (``\xe1\x80`` = сА) matches it, and dropping such strings from the
#   candidate set flipped Kyrgyz 1996 ``ANTHFL96.DTA`` from refused to
#   decoded.  The truncation test also excludes one cp866 string in that
#   file (``è¢\x83ç`` = швГч, a valid three-byte sequence then a lone lead);
#   the file stays refused on its 46 other candidates.
# * A DOS code page.  Kyrgyz Republic 1996-98 and Kazakhstan 1996 are cp866
#   Cyrillic (``\x8d\x85\x92`` = НЕТ); Albania 2002-05 is cp437/cp850
#   (``KOR\x80E`` = KORÇE, and ``Albania/2004/_/cluster_features.py`` keys on
#   that ``\x80``); Panama 1997 is cp850 (``dom\x82sticos``).  cp1252 would
#   turn visible damage into plausible-looking damage (``KOR€E``,
#   ``dom‚sticos``).
#
# So the decision is per FILE -- one file, one writer, one code page -- over
# every candidate string in it (value labels as well as str columns).  A file
# is re-decoded only if (a) no candidate contains one of the five bytes cp1252
# leaves undefined (0x81 0x8D 0x8F 0x90 0x9D: a cp1252 writer cannot emit
# them), and (b) no candidate puts a cp1252 SYMBOL between two letters --
# ``€`` ``‚`` ``„`` ``…`` ``†`` ``‡`` ``ˆ`` ``‰`` ``•`` ``ƒ`` (DOS accented
# letters land there) -- where the cp1252 LETTERS (Š Œ Ž š œ ž Ÿ) and the
# apostrophes and dashes (’ ‘ – —) are word-internal in real text (``Men’s``,
# ``Kruševac``, ``CAPENTRY—FURNITURE``).  (b) is a stated tolerance, not a
# discovered boundary.  On the held corpus (a) and (b) together refuse
# exactly the Albania / Panama / Kyrgyz / Kazakhstan files -- 58 of the 226
# pre-118 files holding a candidate -- and nothing else; the other 168 are
# re-decoded (census and its re-run tool: ``slurm_logs/gh805_cp1252/``).
# A refused file is served exactly as before.
#
# Scope gates, both deliberate: only a format < 118 head (pandas chose latin-1
# there; a format-118 file is UTF-8 and a C1 code point in it is damage
# upstream of the file -- Mali 2017-18, GhanaSPS 2013-14), and only when the
# caller passed no ``encoding=`` (a declared encoding is an explicit override,
# and ``from_dta`` already applies it to value labels).
_C1_RE = re.compile('[\x80-\x9f]')
_CP1252_HOLES = frozenset('\x81\x8d\x8f\x90\x9d')
_CP1252_C1 = {chr(b): bytes([b]).decode('cp1252')
              for b in range(0x80, 0xa0) if chr(b) not in _CP1252_HOLES}
_CP1252_TRANSLATION = str.maketrans(_CP1252_C1)
#: cp1252 C1 decodes that are legitimately word-internal: the letters
#: (ƒ excluded -- the florin sign, and a DOS ``â``) and apostrophes / dashes.
_CP1252_WORD_INTERNAL = frozenset('ŠŒŽšœžŸ'
                                  '’‘–—')


def _cp1252_candidate(s) -> bool:
    """True for a str carrying a C1 code point that is not a UTF-8 double
    encoding -- intact, or truncated at the end of the string (see the block
    comment) -- and is latin-1 encodable, i.e. came out of a latin-1 decode."""
    if not isinstance(s, str) or not _C1_RE.search(s):
        return False
    try:
        b = s.encode('latin-1')
        b.decode('utf-8')
    except UnicodeEncodeError:
        return False
    except UnicodeDecodeError as exc:
        # Truncated double: valid UTF-8 up to an incomplete final sequence,
        # with at least one complete multibyte sequence before the cut.
        return not (exc.reason == 'unexpected end of data'
                    and max(b[:exc.start], default=0) >= 0x80)
    return False


def _cp1252_plausible(s: str) -> bool:
    """False when *s* holds a cp1252 hole byte, or a C1 code point whose cp1252
    decode is a symbol sitting between two letters (see the block comment)."""
    for i, ch in enumerate(s):
        if ch in _CP1252_HOLES:
            return False
        decoded = _CP1252_C1.get(ch)
        if decoded is None or decoded in _CP1252_WORD_INTERNAL:
            continue
        before = s[i - 1] if i else ' '
        after = s[i + 1] if i + 1 < len(s) else ' '
        if before.isalpha() and after.isalpha():
            return False
    return True


def _cp1252_redecode_map(strings) -> dict[str, str]:
    """``{latin-1 string: cp1252 string}`` for a file's *strings*, or ``{}``
    when the file has no candidate or is refused as a whole (see above)."""
    candidates = {s for s in strings if _cp1252_candidate(s)}
    if not candidates or not all(_cp1252_plausible(s) for s in candidates):
        return {}
    return {s: s.translate(_CP1252_TRANSLATION) for s in candidates}


def _redecode_cp1252(out, f):
    """Re-decode the cp1252 strings of a pre-118 ``.dta`` read (GH #805).

    *out* is what ``from_dta`` returned: a DataFrame (value labels already
    substituted into their columns) or, under ``categories_only``, a
    ``{var: {code: label}}`` dict.  *f* is the stream or path it was read
    from; the file's full value-label table is re-read from it only when
    *out* holds a candidate string, so a file without one costs a scan of its
    string columns' distinct values and nothing more.  Returns *out*
    unchanged, by identity, when nothing is re-decoded; never adds, drops or
    reorders a row or a column, and keeps every dtype.
    """
    hit_cols = {}
    if isinstance(out, dict):
        found = {lab for labels in out.values() for lab in labels.values()
                 if _cp1252_candidate(lab)}
    else:
        for c in out.columns:
            if out[c].dtype == object or pd.api.types.is_string_dtype(out[c]):
                hits = [v for v in out[c].unique() if _cp1252_candidate(v)]
                if hits:
                    hit_cols[c] = hits
        found = {v for hits in hit_cols.values() for v in hits}
    if not found:
        return out

    # The verdict is per file: add the labels nothing in *out* uses.
    try:
        if not isinstance(f, (str, Path)):
            f.seek(0)
        with pd.io.stata.StataReader(f) as reader:
            labels = reader.value_labels()
        found.update(lab for m in labels.values() for lab in m.values())
    except (ValueError, struct.error, OSError):
        pass
    mapping = _cp1252_redecode_map(found)
    if not mapping:
        return out

    if isinstance(out, dict):
        return {var: {code: mapping.get(lab, lab) if isinstance(lab, str) else lab
                      for code, lab in labels.items()}
                for var, labels in out.items()}
    out = out.copy(deep=False)
    for c, hits in hit_cols.items():
        col = out[c].copy()
        hit = col.isin(hits)
        col[hit] = col[hit].map(mapping)
        out[c] = col
    return out


# SPSS and the text tail (GH #1002).  Two more admissions, same principle as
# the Stata sniff: a reader is tried only on a file that claims its format.
#
# * SPSS system files open with ``$FL2`` (``.sav``) or ``$FL3`` (compressed
#   ``.zsav``).  The path-string retry used to hand EVERY file to
#   ``pd.read_spss``, whose ``ReadstatError`` is not in that ``except`` -- so
#   a file that was never SPSS escaped as "Unable to read from file" and the
#   chain's own failure was discarded.
# * ``read_csv`` / ``read_fwf`` under a permissive encoding (``latin-1``
#   decodes every byte) turn any binary file into a frame -- an empty
#   ``(0, 1)`` one, its column named after the header bytes.  A head that
#   decodes to C0 control characters (NUL above all) is not text, and the
#   text readers are not tried on it.

#: Suffixes that claim SPSS content, whatever the first bytes say.
_SPSS_SUFFIXES = frozenset({'.sav', '.zsav'})

#: C0 control characters that occur in genuine text files (tab, newlines,
#: vertical tab, form feed, and the DOS end-of-file ``^Z``).
_TEXT_CONTROLS = frozenset('\t\n\r\x0b\x0c\x1a')


def _is_spss(head: bytes, fn) -> bool:
    """True when *fn*'s suffix or *head*'s magic claims an SPSS system file.

    The magics are ``$FL2`` (``.sav``) and ``$FL3`` (``.zsav``), written
    inline: a tuple of ``bytes`` is not a serialisable build constant
    (``_build_registry._ser``), and inline they are fingerprinted with this
    function's source.
    """
    return (Path(fn).suffix.lower() in _SPSS_SUFFIXES
            or head[:4] in (b'$FL2', b'$FL3'))


def _is_binary_head(head: bytes, encoding: str | None) -> bool:
    """True when *head* is not text under *encoding* (default UTF-8).

    Not text: it fails to decode, or decodes to a C0 control character
    other than ordinary whitespace.  Decoding is incremental so a multibyte
    character cut by the sniff window is not mistaken for an error.  An
    empty head (unsniffable stream) and an unknown encoding answer False,
    leaving the text readers to behave -- and fail -- exactly as before.
    """
    if not head:
        return False
    try:
        decoder = codecs.getincrementaldecoder(encoding or 'utf-8')()
    except LookupError:
        return False
    try:
        text = decoder.decode(head, final=False)
    except UnicodeDecodeError:
        return True
    return any(ch < ' ' and ch not in _TEXT_CONTROLS for ch in text)


def _read_sas_xport(f, fn, encoding: str | None) -> pd.DataFrame:
    """Read a SAS Transport (XPORT) file through ``pandas.read_sas``.

    Not wrapped in a ``try``: the magic bytes have already said what the file
    is, so a failure here is a broken XPORT file and must stay loud rather
    than fall through to ``read_csv``.  Character variables are decoded as
    ``latin-1`` unless the caller says otherwise -- ``read_sas`` with
    ``encoding=None`` hands back raw ``bytes``, which no other reader in the
    chain does.  (All 39 Peru 1990 files are numeric-only; the default is for
    the next XPORT survey.)
    """
    if not isinstance(f, (str, Path)):
        f.seek(0)
    return pd.read_sas(f, format='xport', encoding=encoding or 'latin-1')


def _restore_parquet_index_string_policy(df, pandas_metadata):
    """Restore only the recorded string NA policy of physical index fields.

    Arrow reconstructs index fields before its data-column extension-dtype
    restoration. Bind physical descriptors to positions, not logical names:
    those can be absent or duplicated. Keep the storage Arrow actually read.
    Missing/ambiguous mappings and non-physical (e.g. range) descriptors are
    left alone; this is not a metadata repair or a general index cast.
    """
    if not isinstance(pandas_metadata, dict):
        return df
    fields = pandas_metadata.get('index_columns')
    columns = pandas_metadata.get('columns')
    if (not isinstance(fields, list) or not fields
            or not all(isinstance(field, str) for field in fields)
            or len(fields) != df.index.nlevels
            or len(set(fields)) != len(fields)
            or not isinstance(columns, list)):
        return df

    by_field = {}
    for column in columns:
        if not isinstance(column, dict):
            return df
        field = column.get('field_name')
        if not isinstance(field, str) or field not in fields:
            continue
        if field in by_field:
            return df
        by_field[field] = column
    if len(by_field) != len(fields):
        return df

    index = df.index
    levels = index.levels if isinstance(index, pd.MultiIndex) else [index]
    positions = []
    replacements = []
    for position, field in enumerate(fields):
        recorded = by_field[field].get('numpy_type')
        level = levels[position]
        if (recorded not in ('string', 'str')
                or not isinstance(level.dtype, pd.StringDtype)):
            continue
        dtype = pd.StringDtype(
            storage=level.dtype.storage,
            na_value=pd.NA if recorded == 'string' else np.nan,
        )
        if level.dtype != dtype:
            positions.append(position)
            replacements.append(level.astype(dtype))

    if positions:
        if isinstance(index, pd.MultiIndex):
            # Only NA policy changes: level labels/order/length are identical.
            # Do not recode, prune unused levels or re-infer code dtypes.
            df.index = index.set_levels(
                replacements, level=positions, verify_integrity=False,
            )
        else:
            df.index = replacements[0]
    return df


def _read_parquet_with_index_policy(f, *, read_errors=(), inspect_metadata=None, **kwargs):
    """Read an already-open parquet stream and its same-file index policy.

    Return (frame, None), or (None, error) for only the caller's existing
    payload-read errors. Footer/metadata/restoration errors stay outside
    that catch. Callers retain their own miss, format and fallback policy.
    No source lookup, path reopening, audit or non-parquet parser runs here.
    """
    try:
        df = pd.read_parquet(f, **kwargs)
    except read_errors as error:
        return None, error
    import pyarrow.parquet as pq
    schema = pq.read_schema(f)
    df = _restore_parquet_index_string_policy(df, schema.pandas_metadata)
    if inspect_metadata is not None:
        inspect_metadata(df, schema.metadata or {})
    return df, None


def _read_managed_parquet_cache(path, *, open_errors=(), check_null=False, engine=None,
                                inspect_metadata=None):
    """Read one caller-owned cache, separating payload failure from policy.

    Only initial pd.read_parquet OSError/ArrowInvalid is recoverable1071.
    Open errors retain each gate's existing policy; footer/index restoration
    and the former get_dataframe null audit remain outside that catch.
    Engine is explicit only on former get_dataframe routes (pyarrow); wave
    gates keep their previous pandas default. The opened identity lets the
    owner reject precisely the old entry.
    Raw/user files and newly produced outputs must keep their strict reader.
    """
    try:
        stream = open(path, 'rb')
    except open_errors as error:
        return None, error, None
    with stream:
        identity = os.fstat(stream.fileno())
        frame, error = _read_parquet_with_index_policy(
            stream, read_errors=(OSError, ArrowInvalid),
            **({'engine': engine} if engine is not None else {}),
            **({'inspect_metadata': inspect_metadata} if inspect_metadata is not None else {}))
    if error is not None:
        return None, error, identity
    if check_null:
        frame = check_read(frame, path)
    return frame, None, identity


def _read_script_wave_parquet(path, *, recover=False):
    """Script-Wave payload and audit metadata from one open file (GH #1045).

    An old, managed candidate may reject its observed inode after initial
    payload IO/ArrowInvalid. New and retained producer outputs stay strict.
    Index-policy and audit exceptions do not authorize a cache rejection.
    """
    with open(path, 'rb') as stream:
        if recover:
            observed = os.fstat(stream.fileno())
            frame, error = _read_parquet_with_index_policy(
                stream, read_errors=(OSError, ArrowInvalid))
            if error is not None:
                return None, error, observed, None
        else:
            observed = None
            frame, _ = _read_parquet_with_index_policy(stream)
        return frame, None, observed, _CountryCacheFooter(stream)


def _read_open_country_parquet_cache(path, stream):
    """Managed country payload from the same descriptor as its admission."""
    identity = os.fstat(stream.fileno())
    stream.seek(0)
    frame, error = _read_parquet_with_index_policy(
        stream, read_errors=(OSError, ArrowInvalid), engine='pyarrow')
    if error is not None:
        return None, error, identity
    return check_read(frame, path), None, identity


def _validate_stata_missing_map(option):
    """Validate the explicit source-column -> extended-tag -> label option."""
    if option is None:
        return {}
    if not isinstance(option, dict):
        raise ValueError('stata_missing_map must be a column/tag/label dictionary')
    if not option:
        return {}
    for column, tags in option.items():
        if not isinstance(column, str) or not column or not isinstance(tags, dict) or not tags:
            raise ValueError('stata_missing_map needs named source columns and nonempty tag maps')
        for tag, label in tags.items():
            if (not isinstance(tag, str) or len(tag) != 2 or tag[0] != '.'
                    or tag[1] not in 'abcdefghijklmnopqrstuvwxyz' or not isinstance(label, str)):
                raise ValueError('stata_missing_map requires extended tags .a through .z and string labels')
    return option


def _overlay_stata_missing_map(frame, stream, option, release):
    """Overlay only requested typed tags onto the ordinary decoder output.

    Finite values, labels and encoding remain owned by normal from_dta.
    Formats <=111 have only a single missing distinction in pandas' reader.
    """
    if release is None or release <= 111:
        raise ValueError('stata_missing_map requires a Stata format supporting extended missing tags')
    from pandas.io.stata import StataMissingValue
    stream.seek(0)
    with pd.io.stata.StataReader(stream) as reader:
        native = reader.read(columns=list(option), convert_missing=True,
                             convert_categoricals=False, convert_dates=False)
    if (not isinstance(frame, pd.DataFrame) or len(native) != len(frame)
            or not native.index.identical(frame.index)
            or any(column not in frame.columns or column not in native.columns for column in option)):
        raise ValueError('stata_missing_map native scan does not match decoded rows/index/columns')
    out = frame.copy(deep=True)
    for column, tags in option.items():
        for tag, label in tags.items():
            mask = native[column].map(lambda value: isinstance(value, StataMissingValue)
                                      and value.string == tag)
            if mask.any():
                values = out[column]
                if not (pd.api.types.is_object_dtype(values.dtype)
                        or isinstance(values.dtype, pd.StringDtype)):
                    values = values.astype(object)
                out[column] = values.mask(mask, label)
    return out


_DVC_L1_STATA_CAPTURE = contextvars.ContextVar("_DVC_L1_STATA_CAPTURE", default=None)


@contextmanager
def _capture_dvc_l1_stata(fn: str | Path, *, expected_address: str | None = None):
    """Observe a named, successfully decoded L1 Stata object (GH #1696).

    An empty result means the stock reader could not establish an identity.
    The declaration is a selector, never evidence about the decoded bytes.
    A caller may bind its own previously registered raw address. The address
    selected by the current sidecar must then also match that registration.
    Only the exact opt-in call takes a snapshot. Do not persist the collector
    itself on a DataFrame or use it as an availability or cache-generation gate.
    """
    result = {}
    token = _DVC_L1_STATA_CAPTURE.set((os.path.abspath(fn), result, expected_address))
    try:
        yield result
    finally:
        _DVC_L1_STATA_CAPTURE.reset(token)



class LocalSourceUnavailable(RuntimeError):
    """A speculative read cannot use the declared already-local object."""


@dataclass
class _LocalSourceRead:
    role: Path
    path: Path
    stream: Any
    identity: tuple
    address: str | None
    decoded: bool = False


_LOCAL_SOURCE_READ = contextvars.ContextVar('_LOCAL_SOURCE_READ', default=None)


def _local_source_identity(stream):
    st = os.fstat(stream.fileno())
    if not stat.S_ISREG(st.st_mode):
        raise LocalSourceUnavailable('the admitted local source is not a regular file')
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)


@contextmanager
def local_source_only(absolute_dta: str | Path):
    """Hold one already-admissible Stata stream for the canonical reader.

    This scope only establishes local source custody, not the caller's Wave
    generation. An unavailable source does not trigger any remote fallback.
    A genuine parse failure from the admitted stream still propagates.
    """
    role = Path(absolute_dta)
    if not role.is_absolute() or role.suffix.lower() != '.dta':
        raise ValueError('local source admission needs an absolute Stata role')
    role = Path(os.path.abspath(role))
    tier = source_tier(role)
    address = None
    if tier == 'dvc':
        # Validate the actual sidecar address before choosing a layout, not
        # a suffix reconstructed from an already resolved unverified path.
        path = _dvc_cache_path(role, _require_md5=True)
        if path is not None:
            address = path.parent.name + path.name
    elif tier == 'local':
        if _is_polluted_workspace_copy(role):
            raise LocalSourceUnavailable(f'{role}: local alias is a tracked workspace copy')
        try:
            _refuse_intree_source(role)
        except InTreeSourceError as exc:
            raise LocalSourceUnavailable(f'{role}: local source not admitted') from exc
        path = role
    else:
        path = None
    if path is None:
        raise LocalSourceUnavailable(f'{role}: no admitted local source')
    try:
        if not path.is_file():
            raise LocalSourceUnavailable(f'{role}: local source is not a regular file')
        stream = path.open('rb')
    except OSError as exc:
        raise LocalSourceUnavailable(f'{role}: cannot open existing local source') from exc
    with stream:
        try:
            identity = _local_source_identity(stream)
        except OSError as exc:
            raise LocalSourceUnavailable(f'{role}: cannot observe existing local source') from exc
        admitted = _LocalSourceRead(role, path, stream, identity, address)
        token = _LOCAL_SOURCE_READ.set(admitted)
        try:
            yield admitted
            try:
                stable = _local_source_identity(stream) == identity
            except OSError:
                stable = False
            if not stable:
                admitted.decoded = False
                raise LocalSourceUnavailable(f'{role}: local source changed while open')
        finally:
            _LOCAL_SOURCE_READ.reset(token)


@contextmanager
def _pyreadstat_path(f, suffix):
    """Give path-only decoders a closed file, even on Windows."""
    if isinstance(f, str):
        yield f
        return
    from shutil import copyfileobj
    f.seek(0)
    tmp = tempfile.NamedTemporaryFile(suffix=suffix, delete=False)
    try:
        with tmp:
            copyfileobj(f, tmp)
        yield tmp.name
    finally:
        os.unlink(tmp.name)


def get_dataframe(fn: str | Path, convert_categoricals: bool = True, encoding: str | None = None, categories_only: bool = False, stata_missing_map: dict[str, dict[str, str]] | None = None, missing_codes: bool = True, columns: list[str] | tuple[str, ...] | None = None) -> pd.DataFrame:
    """From a file named fn, try to return a dataframe.

    Hope is that caller can be agnostic about file type,
    or if file is local or on a dvc remote.

    missing_codes (GH #1983): decode the country's missing-value codes for
    this file -- tier A where every value label of the variable is
    nonresponse (``_/missing_codes_tier_a.yml``, role decode) and the curated
    tier-B decisions (``_/missing_codes.yml``) -- to NA, and file a report.
    ``False`` is native access: the frame exactly as stored.

    stata_missing_map explicitly maps selected Stata source-column extended
    tags (e.g. {"answer": {".d": "Not applicable"}}) to labels before
    extraction. It adds one selected-column native scan; all other decoding
    and the omitted/empty-option fallback remain unchanged.

    columns (GH #2030): Stata only. Pass a list or tuple of names, even
    for a single column. Return just these columns, in this
    order, so an undecodable string in a column nobody asked for cannot stop
    the read (Malawi 2016-17 ``ag_mod_d.dta``, ``ag_d55_2oth``).  File
    resolution, the in-tree refusal, the missing-code decode and the
    null-read audit are the full read's.  The decoders are the full read's
    too: pandas reads the whole file and the columns are selected from it,
    so where a full read works the result is that read's columns; where
    pandas cannot decode the file, pyreadstat reads only these columns (its
    dtypes, as on the full read's fallback).  A requested column the file
    does not carry raises ``KeyError`` naming it; a requested column that
    cannot be decoded raises the full read's ``ValueError``.  Another format
    raises ``ValueError``.  A file with curated missing-code decisions
    (``_/missing_codes.yml``) still needs each decision's variable among
    ``columns`` (``MissingCodeConfigError``, as for any subset reader).
    """
    # An invalid repeat request cannot leave a prior success on record.
    # Match the named role before validation without resolving a source path
    # (which can create directories). Recheck any redirected path below.
    capture = _DVC_L1_STATA_CAPTURE.get()
    admitted = _LOCAL_SOURCE_READ.get()
    if capture is not None and os.path.abspath(fn) == capture[0]:
        capture[1].clear()
    if admitted is not None and Path(os.path.abspath(fn)) == admitted.role:
        admitted.decoded = False
    missing_map = _validate_stata_missing_map(stata_missing_map)
    if missing_map and categories_only:
        raise ValueError('stata_missing_map requires a data read, not categories_only')
    if columns is not None:
        if isinstance(columns, (str, bytes)):
            raise ValueError('columns must be a sequence of names, e.g. ["id"]')
        columns = list(columns)
        if (not columns or not all(isinstance(c, str) and c for c in columns)
                or len(set(columns)) != len(columns)):
            raise ValueError(f'columns must be distinct non-empty strings; got {columns!r}')
        if categories_only:
            raise ValueError('columns requires a data read, not categories_only')
        if missing_map and not set(missing_map) <= set(columns):
            raise ValueError('stata_missing_map columns must be among columns: '
                             f'{sorted(set(missing_map) - set(columns))}')
    fn = _resolve_data_path(fn)
    receipt = None
    expected_address = None
    if capture is not None and os.path.abspath(fn) == capture[0]:
        # A repeat read that cannot be attested cannot leave older evidence.
        capture[1].clear()
        if not categories_only and Path(fn).suffix.lower() == ".dta":
            receipt = capture[1]
            expected_address = capture[2]

    def local_file(fn):
    # Is the file local?
        try:
            with open(fn, 'rb') as f:
                pass
        except FileNotFoundError:
            return False
        # Hardening: a workspace copy of a DVC-tracked file is pollution
        # from a checkout side effect (manual ``dvc pull``, third-party
        # tool, etc.), not a legitimate fast path.  Refuse to use it so
        # the read goes through the DVC cache (under ``data_root()``)
        # via ``file_system_path`` -> ``_ensure_dvc_pulled`` ->
        # ``DVCFS.open``.  Files without a sister sidecar are allowed
        # OUTSIDE the config tree (user scratch data, WB-fallback
        # downloads under ``data_root()``); inside ``countries_root()``
        # they are refused unless opted in (GH #831,
        # ``_refuse_intree_source``).
        if _is_polluted_workspace_copy(fn):
            warnings.warn(
                f"Refusing workspace copy of DVC-tracked file {fn} "
                f"(sister .dvc sidecar exists). The package tree must "
                f"not contain DVC-tracked data; falling through to the "
                f"DVC cache path. Clean up with: "
                f"find lsms_library/countries -type f -name '*.dta' "
                f"-execdir test -e '{{}}.dvc' \\; -print -delete",
                stacklevel=3,
            )
            return False
        # GH #831: a sidecar-less source inside the config tree is refused
        # (raises) unless the caller opted in.
        _refuse_intree_source(fn)
        return True
    
    def file_system_path(fn):
        # Is the file DVC-tracked?  We answer this by checking for the
        # sidecar directly, NOT by trying ``DVCFS.open(fn)``.  The
        # latter walks the DVC sidecar tree (~10-20s on Lustre per
        # call) just to determine existence.  We only need to know
        # whether a ``.dvc`` sidecar exists at one of the standard
        # interpretations of ``fn``; that's a couple of stat() calls.
        fn_path = Path(fn)
        candidates = (
            [fn_path] if fn_path.is_absolute()
            else [Path.cwd() / fn_path, _COUNTRIES_DIR / fn_path]
        )
        for c in candidates:
            try:
                if (c.parent / f"{c.name}.dvc").exists():
                    return True
            except OSError:
                continue
        # Sidecar not found via the cheap path.  Fall back to DVCFS.open
        # for the rare case where the file is genuinely DVC-tracked but
        # not at one of the standard interpretations.
        try:
            with DVCFS.open(fn) as f:
                pass
            return True
        except FileNotFoundError:
            return False

    def _pyreadstat_via_tempfile(reader, f, suffix, **kwargs):
        """Call a pyreadstat reader on a stream by writing to a temp file."""
        with _pyreadstat_path(f, suffix) as path:
            df_pr, _ = reader(path, **kwargs)
            return df_pr

    def read_file(f,convert_categoricals=convert_categoricals,encoding=encoding, *,
                  _stata_decoded=None):
        # ``.DAT`` with a sibling ``.DCT`` dictionary: read it through the
        # dictionary (see the block comment above ``_parse_dct``).  The
        # suffix test is a pure string compare, so every other file type
        # pays nothing.  A ``.DAT`` whose dictionary is missing or written
        # in a grammar we do not recognise falls through to the legacy
        # chain below, with the same DOS EOF rule for text.
        dct = _load_dct_for(fn)
        if dct is not None:
            if missing_map:
                raise ValueError('stata_missing_map is only supported for Stata data')
            if columns is not None:
                raise ValueError(f'{fn}: columns= is only supported for Stata data (GH #2030)')
            if isinstance(f, str):
                raw = Path(f).read_bytes()
            else:
                f.seek(0)
                raw = f.read()
            return _read_dat_with_dct(raw, dct[0], dct[1], fn=fn,
                                      encoding=encoding)

        # Sniff once; the binary readers below are dispatched on what the
        # first bytes say the file is (see the block comment above
        # ``_sniff_head``).
        head = _sniff_head(f)
        if missing_map and not _is_stata_dta(head):
            raise ValueError('stata_missing_map is only supported for Stata data')
        if columns is not None and not _is_stata_dta(head):
            raise ValueError(f'{fn}: columns= is only supported for Stata data (GH #2030)')
        if Path(fn).suffix.lower() == '.dta' and not _is_stata_dta(head):
            raise ValueError(f'{fn} has a .dta suffix but no Stata header')
        # GH #1070: likewise a ``.parquet``.  Its CSV fallback served a
        # garbage cache parquet as an empty frame, and a text one as rows.
        if Path(fn).suffix.lower() == '.parquet' and not head.startswith(b'PAR1'):
            raise ParquetFormatError(f'{fn} has a .parquet suffix but no Parquet header')

        # SAS Transport (XPORT) -- Peru 1990 ``.SSP`` (GH #699).  Before the
        # SPSS attempt: ``pd.read_spss`` on a path raises ``ReadstatError``
        # for these, which its ``except`` does not list.
        if _is_sas_xport(head):
            return _read_sas_xport(f, fn, encoding)

        # The failure the final error is chained to (GH #1002): the reader
        # whose format the sniff claimed, else the last reader that failed.
        failure = None

        # SPSS -- only for a ``.sav`` / ``.zsav`` suffix or ``$FL2``/``$FL3``
        # magic (GH #1002).  Like a claimed ``.dta``, a claimed SPSS file
        # whose SPSS readers all fail is a broken SPSS file: it raises with
        # the reader's error as cause rather than reaching the text readers.
        if _is_spss(head, fn):
            if isinstance(f, str):
                try:
                    return pd.read_spss(f,convert_categoricals=convert_categoricals)
                except (pd.errors.ParserError, UnicodeDecodeError, TypeError):
                    pass

                # pyreadstat fallback for SAV/SPSS files that pd.read_spss can't handle
                try:
                    df_pr, meta = pyreadstat.read_sav(f, apply_value_formats=convert_categoricals, encoding=encoding)
                    return df_pr
                except (ValueError, pyreadstat.ReadstatError, OSError,
                        NotImplementedError) as exc:
                    # Parser/IO errors only; programmer bugs (TypeError,
                    # AttributeError) propagate.
                    raise ValueError(f'{fn} claims SPSS but cannot be decoded') from exc
            else:
                # SPSS accessed as a stream (e.g. via DVC); pyreadstat needs a path
                try:
                    return _pyreadstat_via_tempfile(
                        pyreadstat.read_sav, f,
                        Path(fn).suffix.lower() if Path(fn).suffix.lower() in _SPSS_SUFFIXES else '.sav',
                        apply_value_formats=convert_categoricals, encoding=encoding)
                except (ValueError, pyreadstat.ReadstatError, OSError,
                        NotImplementedError) as exc:
                    raise ValueError(f'{fn} claims SPSS but cannot be decoded') from exc

        df, parquet_error = _read_parquet_with_index_policy(
            f, engine='pyarrow', read_errors=(ArrowInvalid,),
        )
        if parquet_error is not None:
            if Path(fn).suffix.lower() == '.parquet':
                raise ParquetFormatError(f'{fn} has a Parquet header but cannot be decoded') from parquet_error
            failure = parquet_error
        else:
            return df

        # Stata -- only when the header says so (GH #712).  Handed a file
        # that is NOT Stata, ``StataReader`` reads a garbage header and dies
        # with whatever that garbage dictates (``KeyError``, ``MemoryError``);
        # the ``except`` below is deliberately NOT widened to absorb that,
        # because a real ``.dta`` that fails must stay loud.
        if _is_stata_dta(head):
            try:
                f.seek(0)
                out = from_dta(f,convert_categoricals=convert_categoricals,encoding=encoding,categories_only=categories_only)
            except (ValueError, struct.error) as exc:
                if missing_map:
                    raise ValueError('stata_missing_map cannot use a tag-losing fallback decoder') from exc
                failure = exc
            else:
                # GH #805: pandas decoded this file as latin-1; re-decode its
                # cp1252 strings (see the block comment above _C1_RE).
                release = _stata_release(head)
                if encoding is None and release is not None and release < 118:
                    out = _redecode_cp1252(out, f)
                if columns is not None:
                    # Validate the projection before the native tag scan so
                    # an absent field raises the same KeyError either way.
                    out = _select_columns(out, columns, fn)
                if missing_map:
                    out = _overlay_stata_missing_map(out, f, missing_map, release)
                if _stata_decoded is not None:
                    _stata_decoded.append(True)
                return out

            if columns is not None:
                return _read_stata_columns(f, fn, columns, convert_categoricals, encoding)
            try:
                # pyreadstat handles older Stata formats that pandas StataReader cannot.
                if isinstance(f, str):
                    df_pr, meta = pyreadstat.read_dta(f, apply_value_formats=convert_categoricals, encoding=encoding)
                    return df_pr
                else:
                    return _pyreadstat_via_tempfile(
                        pyreadstat.read_dta, f, Path(fn).suffix or '.dta',
                        apply_value_formats=convert_categoricals, encoding=encoding)
            except (ValueError, pyreadstat.ReadstatError, OSError,
                    NotImplementedError) as exc:
                # A claimed DTA whose binary decoders both failed must not
                # become CSV under a permissive encoding such as latin-1.
                if Path(fn).suffix.lower() == '.dta':
                    raise ValueError(f'{fn} has a Stata header but cannot be decoded') from exc
                # Other suffixes retain the existing format fallback --
                # which the text gate below now closes for a binary head.
                failure = exc
            sniffed_failure = failure
        else:
            sniffed_failure = None

        # Text readers only for a head that is text (GH #1002).  The binary
        # readers between them (Excel, Feather) are tried either way.
        binary = _is_binary_head(head, encoding)

        if not binary:
            try:
                f.seek(0)
                # If CSV fails, the remaining readers still get the original stream.
                csv_input = (_dat_csv_input(f, encoding)
                             if Path(fn).suffix.lower() == '.dat' else f)
                return pd.read_csv(csv_input, encoding=encoding)
            except (pd.errors.ParserError, UnicodeDecodeError) as exc:
                failure = exc

        try:
            f.seek(0)
            return pd.read_excel(f)
        except (pd.errors.ParserError, UnicodeDecodeError, ValueError) as exc:
            failure = exc

        try:
            f.seek(0)
            return pd.read_feather(f)
        except (pd.errors.ParserError, UnicodeDecodeError,ArrowInvalid) as exc:
            failure = exc

        if not binary:
            try:
                f.seek(0)
                return pd.read_fwf(f)
            except (pd.errors.ParserError, UnicodeDecodeError) as exc:
                failure = exc

        if binary:
            raise ValueError(
                f"{fn}: no binary reader accepted this file and its header "
                f"{head[:8]!r} is binary, not text under encoding "
                f"{encoding or 'utf-8'!r}; refusing the text readers "
                f"(GH #1002)") from (sniffed_failure or failure)
        raise ValueError(f"Unknown file type for {fn}.") from (sniffed_failure or failure)

    def retry_with_path(first, path):
        """The path-string retry, for SPSS only (GH #1002).

        ``pd.read_spss`` wants a filename, so a claimed SPSS file whose
        stream read failed is retried by path.  Nothing else is: every other
        reader in the chain takes the stream, and the retry used to hand
        every file to ``pd.read_spss``, replacing the chain's own failure
        with an unrelated ``ReadstatError``.  If the retry fails too, the
        stream failure is kept as its explicit ``__cause__``.
        """
        if not _is_spss(_sniff_head(str(path)), fn):
            raise first
        try:
            return read_file(str(path), convert_categoricals=convert_categoricals,
                             encoding=encoding)
        except Exception as second:
            if second.__cause__ is None and second is not first:
                second.__cause__ = first
            raise

    captured = None

    def decode_l1(stream, address, *, verify_address=False):
        nonlocal captured
        if verify_address or (receipt is not None
                              and (expected_address is None or address == expected_address)):
            # Decode the very bytes that get compared, without re-opening the
            # source or relying on a sidecar alone.
            snapshot = stream.read()
            if verify_address and hashlib.md5(snapshot, usedforsecurity=False).hexdigest() != address:
                raise LocalSourceUnavailable(f'{fn}: existing L1 bytes do not match the declared source')
            stata_decoded = []
            df = read_file(io.BytesIO(snapshot), convert_categoricals=convert_categoricals,
                           encoding=encoding, _stata_decoded=stata_decoded)
            # Only actual canonical Stata decode can establish a receipt.
            if (receipt is not None and (expected_address is None or address == expected_address)
                    and stata_decoded and (verify_address
                    or hashlib.md5(snapshot, usedforsecurity=False).hexdigest() == address)):
                captured = hashlib.sha256(snapshot).hexdigest()
            return df
        return read_file(stream, convert_categoricals=convert_categoricals, encoding=encoding)

    if admitted is not None:
        if Path(os.path.abspath(fn)) != admitted.role:
            raise LocalSourceUnavailable(f'{fn}: outside the bound local source role')
        admitted.decoded = False
        admitted.stream.seek(0)
        if admitted.address is None:
            df = read_file(admitted.stream, convert_categoricals=convert_categoricals,
                           encoding=encoding)
        else:
            df = decode_l1(admitted.stream, admitted.address, verify_address=True)
    elif local_file(fn):
        try:
            with open(fn,mode='rb') as f:
                df = read_file(f,convert_categoricals=convert_categoricals,encoding=encoding)
        except (TypeError,ValueError) as first: # Needs filename?
            df = retry_with_path(first, fn)
    elif file_system_path(fn):
        # Layer-1 (raw .dta blob) caching.  After ``_ensure_dvc_pulled``
        # populates the cache, we open the cache file *directly* rather
        # than via ``DVCFS.open()``.  Why: ``DVCFS.open()`` resolves the
        # virtual path through DVC's filesystem, which walks the
        # ``.dvc`` sidecar tree on Lustre (~10-20s per call when cold).
        # We already have everything needed to find the cache file: the
        # md5 from the sidecar (parsed by ``_dvc_cache_path``) and the
        # canonical cache layout at ``_DVC_CACHE_DIR``.  See
        # ``slurm_logs/HANDOFF_2026-05-07.org`` for the profiling data
        # (167s of a 198s ``Country.household_roster()`` call was in
        # ``_DVCFileSystem.open``; bypassing it brings that to ~ms).
        _ensure_dvc_pulled(fn)
        cache_path = _dvc_cache_path(fn)
        if cache_path is not None:
            try:
                with open(cache_path, mode='rb') as f:
                    address = (cache_path.parent.name + cache_path.name
                               if receipt is not None else None)
                    df = decode_l1(f, address)
            except (TypeError, ValueError) as first:  # Reader needs a filename, not a stream
                df = retry_with_path(first, cache_path)
        else:
            # No usable cache file (sidecar missing/corrupt or fetch failed).
            # Fall back to ``DVCFS.open`` for streaming.  Slow but correct.
            try:
                with DVCFS.open(fn, mode='rb') as f:
                    df = read_file(f, convert_categoricals=convert_categoricals, encoding=encoding)
            except TypeError as first:  # Needs filename?
                df = retry_with_path(first, fn)

    else:
        # Neither local nor DVC-tracked at ``countries_root()``:
        # ``file_system_path`` has already consulted the sidecar at cwd and
        # at the countries root AND ``DVCFS.open`` (rooted at the countries
        # root) before we get here, so the only route left is the WB
        # Microdata download.  GH #810: this branch used to try
        # ``dvc.api.open(fn, mode='rb')`` first, with no ``repo=`` -- DVC
        # then resolved the repository from the CURRENT WORKING DIRECTORY
        # and walked every ``*.dvc`` beneath it: 300-450 s per missing
        # source from ``/tmp``, a ``YAMLValidationError`` raised on an
        # unrelated malformed pytest fixture, and a ``BrokenProcessPool``
        # when the walk ran inside a forked build worker (Nepal).  A
        # missing source now fails fast, from any cwd, with the error the
        # callers already handle (``FileNotFoundError``; ``grab_data`` catches
        # it in its nested ``get_data``). ``df_data_grabber`` lets missing
        # files propagate: its ``missing_ok`` covers missing columns only.
        #
        # Two things about the WB route are NEW here, not "as before"
        # (red team, 2026-09-24).  (1) It was previously UNREACHABLE from
        # this branch: ``dvc.api.open`` raised ``PathMissingError`` -- a
        # ``DvcException``, outside the caught ``(OSError, ValueError,
        # KeyError, ImportError)`` -- so ``_try_get_data_file`` never ran
        # for a plain missing source.  (2) ``get_data_file`` swallows its
        # own network/HTTP/timeout errors to ``None`` (``_get_catalog_idno``,
        # ``_find_stata_zip_url``, ``_download_and_extract``), so a WB fetch
        # failure surfaces as THIS ``FileNotFoundError``, never as a
        # propagated network error.  Cost per missing source: online, a few
        # seconds of WB catalog calls; offline / firewalled, bounded by the
        # ``urlopen(timeout=30)`` calls in those helpers plus one cached
        # key validation per process (``permissions()`` is memoised).
        # Nepal and Armenia (WB ``SOURCE.org``, no microdata) pay it on
        # every cold read.
        local_path = _try_get_data_file(fn)
        if local_path is not None:
            # ``get_data_file`` answers from the config tree first (step 1),
            # so the same GH #831 policy applies to what it hands back.
            _refuse_intree_source(local_path)
        if local_path is None:
            raise FileNotFoundError(
                errno.ENOENT,
                "source is not on disk, has no DVC sidecar under "
                f"{_COUNTRIES_DIR}, and could not be fetched from the World "
                "Bank Microdata Library (see data_access.get_data_file)",
                str(fn),
            )
        with open(local_path, mode='rb') as f:
            df = read_file(f, convert_categoricals=convert_categoricals, encoding=encoding)

    # SITE R of the null-content audit.  The reader's ONLY post-read content
    # check: a frame of the right shape holding nothing is a mis-parse, not
    # empty data, and until this line nothing anywhere looked.  Reporting only
    # -- `check_read` returns `df` unchanged by contract.  Threshold and
    # measurement rationale live in `null_read_audit`; see also its CACHE note
    # (this module's `get_dataframe` IS build-path, so its own source is
    # fingerprinted -- the audit module's is deliberately not).
    if missing_codes and not categories_only:
        # GH #1983: decode before any consumer sees the frame.  A file with no
        # decision costs one dict lookup (``missing_codes.apply_on_read``).
        # Imported by name so the decode is in the build fingerprint
        # (``_build_registry._import_map``); a module attribute would not be.
        from .missing_codes import apply_on_read
        df = apply_on_read(df, fn)
    df = check_read(df, fn)
    if admitted is not None and not categories_only:
        admitted.decoded = True
    if captured is not None:
        receipt["sha256"] = captured
    return df

def _select_columns(df, columns, fn):
    """``df[columns]``, refusing a column the file does not carry (GH #2030)."""
    absent = [c for c in columns if c not in df.columns]
    if absent:
        raise KeyError(f'{fn}: requested columns not in the file: {absent}')
    return df[list(columns)]


def _read_stata_columns(f, fn, columns, convert_categoricals, encoding):
    """pyreadstat read of only *columns* (GH #2030), the full read's fallback
    decoder restricted to what was asked for.  Absent columns raise
    ``KeyError``; a decoding failure raises the full read's ``ValueError``."""
    with _pyreadstat_path(f, Path(fn).suffix or '.dta') as path:
        try:
            _, meta = pyreadstat.read_dta(path, metadataonly=True, encoding=encoding)
        except (ValueError, pyreadstat.ReadstatError, OSError, NotImplementedError) as exc:
            raise ValueError(f'{fn} has a Stata header but cannot be decoded') from exc
        absent = [c for c in columns if c not in set(meta.column_names)]
        if absent:
            raise KeyError(f'{fn}: requested columns not in the file: {absent}')
        try:
            df, _ = pyreadstat.read_dta(path, usecols=list(columns),
                                        apply_value_formats=convert_categoricals,
                                        encoding=encoding)
        except (ValueError, pyreadstat.ReadstatError, OSError, NotImplementedError) as exc:
            raise ValueError(f'{fn} has a Stata header but cannot be decoded '
                             f'in the requested columns {list(columns)}') from exc
        return df[list(columns)]


#def regularize_string(s):

@build_transform()  # build-path: extraction/formatting baked verbatim into the L2 parquet (#522)
def df_data_grabber(fn: str | Path, idxvars: dict[str, Any] | str, convert_categoricals: bool = True, encoding: str | None = None, orgtbl: str | None = None, missing_ok: bool = False, stata_missing_map: dict[str, dict[str, str]] | None = None, **kwargs: Any) -> pd.DataFrame:
    """From a file named fn, grab both index variables and additional variables
    specified in kwargs and construct a pandas dataframe.

    A special case: if fn is an orgfile, grab orgtbl.

    For both idxvars and kwargs, expect one of the three following formats:

     - Simple: {newvarname:existingvarname}, where "newvarname" is the name of
      the variable we want in the final dataframe, and "existingvarname" is the
      name of the variable as it's found in fn; or

     - Tricky: {newvarname:(existingvarname,transformation)}, where varnames are
       as in "Simple", but where "transformation" is a function mapping the
       existing data into the form desired for newvarname; or

     - Trickier: {newvarname:(listofexistingvarnames,transformation)}, where newvarname is
       as in "Simple", but where "transformation" is a function mapping the variables in
       listofexistingvarnames into the form desired for newvarname.

    Options convert_categoricals and encoding are passed to get_dataframe, and
    are documented there.

    Ethan Ligon                                                      March 2024

    """

    def grabber(df,v):
        if isinstance(v,str): # Simple
            if v in df.columns:
                return df[v]
            elif missing_ok:
                return pd.Series(np.nan, index=df.index)
            else:
                raise KeyError(f"{v} not in columns of dataframe.")
        else:
            s,f = v
            if isinstance(f,types.FunctionType):  # Tricky & Trickier
                if isinstance(s,str):
                    if s not in df.columns:
                        if missing_ok:
                            return pd.Series(np.nan, index=df.index)
                        raise KeyError(f"{s} not in columns of dataframe.")
                    return df[s].apply(f)
                else:
                    missing_cols = [c for c in s if c not in df.columns]
                    if missing_cols:
                        if missing_ok:
                            return pd.Series(np.nan, index=df.index)
                        raise KeyError(f"{missing_cols} not in columns of dataframe.")
                    return df[s].apply(f,axis=1)
            elif isinstance(f,dict):
                    if isinstance(s, list) and len(s) > 1:
                        # s refers to multiple columns, we should apply row-wise
                        return df[s].apply(lambda row: f.get(tuple(row), row), axis=1)
                    else:
                        # s is a single column name (string) or single-element list
                        col = s if isinstance(s, str) else s[0]
                        return df[col].map(lambda x: f.get(x, x))
            elif isinstance(f, tuple) and f:
                # The first stage may consume several source columns. Every
                # later stage consumes the preceding Series, not the raw input.
                for step in f:
                    result = grabber(df, (s, step))
                    df = result.to_frame(name="__mapped_value__")
                    s = "__mapped_value__"
                return result

        raise ValueError(df_data_grabber.__doc__)

    # GH #1983 (ruling 2026-12-18): a residence answer decoded from a
    # missing-value code counts the person as present, a skipped question does
    # not, and after the decode both are NA.  So a read that feeds a residence
    # column keeps the decode's mask, and the frame gets a per-person mark
    # (``missing_codes.RESIDENCE_MARK``) -- only where such a cell exists.
    from .missing_codes import RESIDENCE_COLUMNS, collect_masks, residence_mark
    residence = any(k in RESIDENCE_COLUMNS for k in kwargs)
    decode_mask = None
    if orgtbl is None:
        options = {} if stata_missing_map is None else {'stata_missing_map': stata_missing_map}
        with collect_masks() as masks:
            df = get_dataframe(fn,convert_categoricals=convert_categoricals,encoding=encoding, **options)
        if residence and masks:
            decode_mask = masks[-1]     # the outermost read completes last
    else:
        if _validate_stata_missing_map(stata_missing_map):
            raise ValueError('stata_missing_map is not supported for Org tables')
        df = df_from_orgfile(fn,name=orgtbl,encoding=encoding)
        if df.shape[0]==0:
            raise KeyError(f'No table {orgtbl} in {fn}.')

    out = {}

    if isinstance(idxvars,str):
        idxvars={idxvars:idxvars}

    for k,v in idxvars.items():
        out[k] = grabber(df,v)
        # All index variables are identifiers, not quantities.
        # Coerce to string via format_id to prevent float/int IDs
        # (e.g., grappe=1114002.0) and ensure consistent merge keys.
        out[k] = out[k].apply(format_id)

    out = pd.DataFrame(out)

    if len(kwargs):
        try:
            for k,v in kwargs.items():
                out[k] = grabber(df,v)
        except AttributeError as exc:
            # Legacy fallback: a myvar whose value is a literal source-column
            # name can be copied straight across when ``grabber`` cannot parse
            # it.  But when a ``(column, function)`` myvar's *function* raised
            # the AttributeError internally, this fallback instead masks it as
            # a misleading ``KeyError`` on the renamed target key -- which cost
            # real debugging time on GH #476.  Chain the original error so the
            # genuine cause survives when the fallback itself fails.
            try:
                if isinstance(kwargs,str):
                    out[k] = df[k]
                else: # A list?
                    for k in kwargs:
                        out[k] = df[k]
            except Exception as fallback_exc:
                raise fallback_exc from exc
    # When ``kwargs`` (myvars) is empty, ``out`` already holds just
    # the renamed idxvars frame (built above from the ``idxvars`` dict)
    # which is what ``set_index(list(idxvars.keys()))`` needs.  An
    # earlier ``else: out = df`` branch overwrote ``out`` with the raw
    # DataFrame, which still had source column names (``identif`` /
    # ``id4`` etc.) so ``set_index(['i','v'])`` raised
    # ``KeyError: "None of ['i','v'] are in the columns"``.  Two
    # countries hit this: Azerbaijan 1995 and Timor-Leste 2001 sample
    # df_cover (both declare a deliberately-empty ``myvars: {}``).

    coded = residence_mark(kwargs, decode_mask) if residence else None
    if coded is not None:
        from .missing_codes import RESIDENCE_MARK
        out[RESIDENCE_MARK] = pd.array(coded, dtype='boolean')

    out = out.set_index(list(idxvars.keys()))

    return out

# --------------------------------------------------------------------------
# Categorical-mapping LEVELS (GH #953)
# --------------------------------------------------------------------------
#
# A *level* is a directory: a wave's ``_/``, a country's ``_/``, or the
# package root (the cross-country level).  A level holds its tables in either
# or both of two spellings, which are equivalent:
#
#   <level>/categorical_mapping.org       one file, many ``#+name:`` tables
#   <level>/categorical_mapping/*.org     a directory of files, any table in
#                                         any file (conventionally one table
#                                         per file, named after it)
#
# So a level whose file grows unwieldy can split it without changing how a
# table is found, and the cross-country level -- ``lsms_library/
# categorical_mapping/`` -- is an ordinary level rather than a special case.
# A table declared TWICE within one level (file and directory, or two files
# in the directory) is an error, not a precedence rule: see
# :class:`CategoricalMappingConflictError`.

CATEGORICAL_MAPPING_FILE = 'categorical_mapping.org'
CATEGORICAL_MAPPING_DIR = 'categorical_mapping'
#: Documentation, never a mapping table, wherever it sits.
_CATEGORICAL_DOC_FILES = frozenset({'CONTENTS.org'})


class CategoricalMappingConflictError(RuntimeError):
    """A table name is declared more than once in one level or one Org file
    (GH #953, GH #1082).

    Raised both when one categorical-mapping level declares the same table in
    more than one file (GH #953) and when a single ``.org`` file declares the
    same ``#+name:`` more than once, exact or case-folded (GH #1082).

    A ``RuntimeError`` rather than a ``KeyError``/``ValueError`` on purpose:
    the cascade treats those as "not at this rung, try the next one", and a
    conflict silently skipped would resolve the table from a LOWER level --
    the wrong answer, with no signal.
    """


# --------------------------------------------------------------------------
# The KEY column of a categorical table (GH #928, P1)
# --------------------------------------------------------------------------
#
# A table may NAME its key column with an org keyword line directly ABOVE
# its ``#+name:`` line:
#
#     #+key: Original Label
#     #+name: u
#     | Original Label | Preferred Label | Code | ...
#
# Above, not below: Org attaches ``#+name:`` to the next element, so a
# ``#+key:`` line between ``#+name:`` and the table would unname the table
# in Emacs (see :func:`all_dfs_from_orgfile`).
#
# :func:`all_dfs_from_orgfile` records the declaration on the parsed frame as
# ``df.attrs[CATEGORICAL_KEY_ATTR]``; ``country._categorical_key_column`` is
# the one resolver every read-time caller asks.  Optional: an undeclared table
# keys on its first column that is not reserved, exactly as before.

#: ``df.attrs`` slot holding a table's declared ``#+key:`` column.
CATEGORICAL_KEY_ATTR = 'categorical_key'

#: Columns that are never a categorical table's KEY -- neither by declaration
#: nor by position.  ``Preferred Label`` is the canonical VALUE column;
#: ``Status`` and ``Notes`` are reserved for curation metadata (GH #928 P3),
#: so adding either column to a table re-keys nothing.
CATEGORICAL_RESERVED_COLUMNS = frozenset({'Preferred Label', 'Status', 'Notes'})

_ORG_KEY_KEYWORD = '#+key:'


class CategoricalKeyDeclarationError(RuntimeError):
    """A ``#+key:`` line that cannot be honoured (GH #928).

    Raised at PARSE time, naming the file and table: a key naming no column,
    a reserved column, a second ``#+key:`` for one table, a ``#+key:`` line
    BELOW its ``#+name:`` (it unnames the table in Org), or a ``#+key:`` line
    not attached to any ``#+name:``.  A ``RuntimeError`` for the same reason
    as :class:`CategoricalMappingConflictError`: ``load_categorical_level``
    skips a global file that raises ``ValueError``, and the cascade treats a
    ``KeyError`` as "not at this rung" -- either would turn a mistyped
    declaration into a silently re-keyed table.
    """


class EmptyCategoricalTableError(RuntimeError):
    """A level DECLARES a categorical table but it has no data rows (GH #1036).

    ``#+name: foo`` followed by a header only (or by no table at all) used to
    be indistinguishable from a level that never mentions ``foo``:
    ``df_data_grabber`` raises ``KeyError`` for a zero-row table, the cascade
    caught it as "not at this rung", and resolution continued -- to the
    country's table, or to the cross-country one.  The caller got a table the
    level it declared ``foo`` in had overridden, with no signal: the #674
    class of silent resolution, breaking #953's whole-table override.

    A ``RuntimeError`` and NOT a ``KeyError`` / ``ValueError`` / ``LookupError``,
    for the same reason as :class:`CategoricalMappingConflictError`: the rung
    loops of :func:`get_categorical_mapping` and :func:`code_label_map` catch
    those as "absent here", and this error must escape them.  An empty table
    is a declaration the author must finish (fill the table) or retract
    (delete the ``#+name:`` line, which inherits the lower level's table).
    """


def global_categorical_level() -> Path:
    """The cross-country level: the package root, whose
    ``categorical_mapping/`` directory holds the shared tables."""
    return Path(str(files('lsms_library')))


def categorical_mapping_files(level: str | Path) -> list[Path]:
    """The ``.org`` files that make up one level, file first, then the
    directory in sorted order.  Empty when the level declares nothing."""
    level = Path(level)
    out: list[Path] = []
    f = level / CATEGORICAL_MAPPING_FILE
    if f.is_file():
        out.append(f)
    d = level / CATEGORICAL_MAPPING_DIR
    if d.is_dir():
        out.extend(p for p in sorted(d.glob('*.org'))
                   if p.is_file() and p.name not in _CATEGORICAL_DOC_FILES)
    return out


def _org_name_from_line(line: str) -> str | None:
    """Return the stripped table name from an Org ``#+name:`` line, else ``None``."""
    s = line.strip()
    if s.lower().startswith('#+name:'):
        return s.split(':', 1)[1].strip()
    return None


def _org_declares_table(path: Path, tablename: str) -> bool:
    """True iff :func:`df_from_orgfile` would find ``#+name: tablename`` in
    *path* -- the same whole-line, case-insensitive test it uses."""
    target = tablename.strip().lower()
    with open(path, 'r', encoding='utf-8') as fh:
        return any((decl := _org_name_from_line(line)) is not None
                   and decl.lower() == target for line in fh)


def categorical_level_table_file(level: str | Path, tablename: str) -> Path | None:
    """The one file in *level* that declares *tablename*, or ``None``.

    Raises :class:`CategoricalMappingConflictError` when more than one file in
    the level declares it, naming every one.
    """
    hits = [p for p in categorical_mapping_files(level)
            if _org_declares_table(p, tablename)]
    if len(hits) > 1:
        raise CategoricalMappingConflictError(
            f"Table {tablename!r} is declared {len(hits)} times in one "
            f"categorical-mapping level ({Path(level)}): "
            + ', '.join(str(h) for h in hits)
            + ".  A level must declare a table once -- in "
            f"{CATEGORICAL_MAPPING_FILE} OR in {CATEGORICAL_MAPPING_DIR}/, "
            "not both (GH #953).")
    return hits[0] if hits else None


def _matches_packaged_categorical_file(
        path: Path, level: Path, packaged_level: Path, *,
        captured: tuple[bytes, os.stat_result] | None = None) -> bool:
    """Recognize the corresponding installed file, or its unchanged copy."""
    if packaged_level.is_absolute():
        return False
    try:
        package = global_categorical_level().resolve(strict=True)
        reference_level = (package / packaged_level).resolve(strict=True)
        if not reference_level.is_relative_to(package):
            return False
        reference = (reference_level / path.relative_to(level)).resolve(strict=True)
        if not reference.is_relative_to(reference_level):
            return False
        if captured is not None:
            payload, identity = captured
            return os.path.samestat(identity, reference.stat()) or payload == reference.read_bytes()
        return path.samefile(reference) or path.read_bytes() == reference.read_bytes()
    except (OSError, RuntimeError):
        # Missing or inaccessible authority does not change the old reader policy.
        return False


@dataclass(frozen=True)
class _CategoricalFileRead:
    path: Path
    payload: bytes | None
    encoding: str | None
    error: OSError | None

    @property
    def generation(self) -> tuple[Path, bytes | None, str | None]:
        digest = hashlib.sha256(self.payload).digest() if self.payload is not None else None
        return self.path, digest, self.encoding


def _capture_categorical_files(
        level: Path, paths: list[Path],
        packaged_level: Path | None) -> tuple[_CategoricalFileRead, ...]:
    """Capture each selected file once for both the memo key and its parser."""
    reads = []
    for path in paths:
        try:
            with path.open('rb') as fh:
                payload = fh.read()
                identity = os.fstat(fh.fileno())
        except OSError as exc:
            reads.append(_CategoricalFileRead(path, None, None, exc))
            continue
        qualifies = packaged_level is not None and _matches_packaged_categorical_file(
            path, level, packaged_level, captured=(payload, identity))
        reads.append(_CategoricalFileRead(path, payload, 'utf-8' if qualifies else None, None))
    return tuple(reads)


def load_categorical_level(level: str | Path, *, on_unreadable: Any = None,
                           packaged_level: Path | None = None,
                           _snapshot: tuple[_CategoricalFileRead, ...] | None = None,
                           ) -> dict[str, pd.DataFrame]:
    """Every table one level declares, keyed by ``#+name:``.

    The read-time counterpart of :func:`categorical_level_table_file`, with the
    same conflict rule.  ``on_unreadable(path, exc)``, if given, is called for
    a file the org reader cannot parse and that file is skipped (the
    package-global level has always skipped such files); otherwise the parse
    error propagates. ``packaged_level`` names the corresponding level
    relative to the imported package. Only files matching its installed
    resources use explicit UTF-8; custom and unqualified levels keep
    the process default. The private snapshot option parses already captured
    bytes and codec decisions so a memo need not reopen the public paths.
    """
    tables: dict[str, pd.DataFrame] = {}
    source: dict[str, Path] = {}
    level = Path(level)
    items = (((item.path, item) for item in _snapshot) if _snapshot is not None
             else ((path, None) for path in categorical_mapping_files(level)))
    for path, item in items:
        try:
            if item is not None:
                if item.error is not None:
                    raise item.error
                assert item.payload is not None
                with io.TextIOWrapper(io.BytesIO(item.payload), encoding=item.encoding) as fh:
                    found = _all_dfs_from_org_lines(fh.readlines(), path, True, True)
            elif packaged_level is not None and _matches_packaged_categorical_file(
                    path, level, packaged_level):
                found = all_dfs_from_orgfile(path, encoding="utf-8")
            else:
                found = all_dfs_from_orgfile(path)
        except (ValueError, OSError, pd.errors.ParserError) as exc:
            if on_unreadable is None:
                raise
            on_unreadable(path, exc)
            continue
        for name, table in found.items():
            key = name.lower()
            if key in source:
                raise CategoricalMappingConflictError(
                    f"Table {name!r} is declared in both {source[key]} and "
                    f"{path}, which are the same categorical-mapping level "
                    f"({Path(level)}).  Declare it once (GH #953).")
            source[key] = path
            tables[name] = table
    return tables


def _categorical_rungs(dirs: list[str]) -> list[str]:
    """``dirs`` with the cross-country level appended -- global LAST, always.

    Appended rather than expected from the caller because no caller could
    spell it: the third rung every wave module writes (``countries/_/``) is not
    where the shared tables live, and never existed.  Deduplicated by real
    path, so a caller that does name the package root is not searched twice.
    """
    out, seen = [], set()
    for d in list(dirs) + [str(global_categorical_level())]:
        key = os.path.realpath(d)
        if key in seen:
            continue
        seen.add(key)
        out.append(d if d.endswith('/') else d + '/')
    return out


def _raise_if_declared_empty(path: str | Path, tablename: str, rung: str,
                             later_rungs: list[str], levels: bool, fn: str,
                             cause: BaseException,
                             encoding: str | None = None) -> None:
    """Raise :class:`EmptyCategoricalTableError` if *path* declares
    *tablename* and the table has zero data rows (GH #1036); else return.

    Called only on the error path of a rung (``df_data_grabber`` raised), so
    a successful resolution reads nothing extra.  Emptiness is judged by
    re-reading with :func:`df_from_orgfile` -- the parser whose zero-row frame
    made ``df_data_grabber`` raise -- so the two cannot drift.  That parser
    raises ``IndexError`` instead when the declaration runs into end-of-file
    (a ``#+name:`` or header line that is the file's last line); every such
    path has read no data row, so it counts as empty too.  A declared table
    WITH rows that merely lacks the requested column is left to the caller's
    loop, unchanged.
    """
    p = Path(path)
    try:
        if not p.is_file() or not _org_declares_table(p, tablename):
            return
    except (OSError, UnicodeDecodeError):
        return                          # cannot judge: leave the caller's path
    try:
        nrows = df_from_orgfile(p, name=tablename, encoding=encoding).shape[0]
    except IndexError:
        nrows = 0
    if nrows != 0:
        return
    # Name what the empty table would have let through (declaration scan
    # only -- nothing lower is parsed).
    shadowed = None
    for d in later_rungs:
        try:
            if levels:
                hit = categorical_level_table_file(d, tablename)
            else:
                cand = Path(d) / fn
                hit = cand if cand.is_file() and _org_declares_table(cand, tablename) else None
        except (OSError, UnicodeDecodeError, CategoricalMappingConflictError):
            continue
        if hit is not None:
            shadowed = hit
            break
    before = (f"it would have resolved silently from {shadowed}"
              if shadowed is not None
              else "it would have been reported as absent")
    raise EmptyCategoricalTableError(
        f"Categorical table {tablename!r} is declared in {p} (level {rung}) "
        f"but has no data rows.  Until GH #1036 an empty table fell through "
        f"to the next level as if undeclared -- here {before}.  Fill the "
        f"table, or delete its '#+name: {tablename}' line to inherit the "
        f"lower level's table.") from cause


# ``df_data_grabber``'s own keyword options.  Every OTHER keyword reaching it
# names a value column (a myvar); see get_categorical_mapping (GH #674).
_GRABBER_OPTIONS = frozenset({'convert_categoricals', 'encoding', 'missing_ok'})


def _named_packaged_org_encoding(path: Path, level: str) -> str | None:
    """Codec for an already selected, package-authoritative categorical file."""
    rung = Path(level)
    try:
        selected = rung.resolve(strict=True)
        package = global_categorical_level().resolve(strict=True)
        if selected == package:
            packaged_level = Path(".")
        else:
            for root in (package / "countries", countries_root()):
                root = root.resolve()
                if not selected.is_relative_to(root):
                    continue
                rel = selected.relative_to(root)
                if len(rel.parts) in (2, 3) and rel.name == "_":
                    packaged_level = Path("countries") / rel
                    break
            else:
                return None
    except (OSError, RuntimeError):
        return None
    return "utf-8" if _matches_packaged_categorical_file(path, rung, packaged_level) else None


def get_categorical_mapping(fn: str = 'categorical_mapping.org', tablename: str | None = None, idxvars: str = 'Code',
                            dirs: list[str] = ['./','../../_/'], asdict: bool = True, **kwargs: Any) -> dict[Any, Any] | pd.DataFrame | pd.Series:
    """Return one named categorical table, resolved wave -> country -> global.

    **The resolution model** (GH #953).  ``dirs`` is walked in order and the
    FIRST rung that supplies *tablename* wins; every later rung contributes
    nothing.  Callers spell the rungs local-first, so the order is

        wave ``_/``  ->  country ``_/``  ->  cross-country     (global LAST)

    which is what lets ``foo`` mean one thing to most countries while a single
    country varies it locally.  Two properties follow, and people guess the
    second one wrong:

    - fall-through is **per table**.  A rung whose file lacks ``foo`` raises
      ``KeyError``, the loop catches it, and resolution continues.  A country
      file need not mention ``foo`` at all in order to inherit it.  This is
      the good half of the design.
    - override is **whole-table**.  The first rung that HAS ``foo`` supplies
      ALL of it.  A country wanting one local row of ``foo`` must re-list
      every other row; it cannot declare ``foo`` partially.

    **A declared EMPTY table is not an absent one** (GH #1036).  A rung that
    declares ``#+name: foo`` but gives it no data rows (header only, or no
    table at all) raises :class:`EmptyCategoricalTableError` -- a
    ``RuntimeError``, so the rung loop does not catch it -- instead of
    falling through to a lower level, which would hand the caller the very
    table that level's declaration overrides.  To inherit, delete the
    ``#+name:`` line; to disable a mapping, say so in code.  (A declared,
    NON-empty table that lacks the requested value column still raises
    ``KeyError`` and falls through; that is unchanged.)

    **A rung is a LEVEL, and a level has two spellings** (GH #953).  At each
    directory ``d`` in ``dirs`` the table is looked for in
    ``d/categorical_mapping.org`` *and* in any ``d/categorical_mapping/*.org``
    (matched by ``#+name:``, so the file a table sits in does not matter).  A
    level declaring the same table twice -- across files (GH #953) or within
    one file (GH #1082) -- raises :class:`CategoricalMappingConflictError` --
    it is never skipped, because skipping it would resolve the table from a
    lower level.

    **The cross-country level is appended automatically, LAST**:
    :func:`global_categorical_level` (the package root, whose
    ``categorical_mapping/`` holds ``u.org``, ``harmonize_assets.org``, ...).
    Callers cannot spell it themselves: the third rung callers used to write
    (``f'{path}/../../_/'``, and ``'../../../_/'`` in the old default
    ``dirs``) was ``countries/_/``, which never existed and never held the
    shared tables.  Those spellings were removed with this change; the
    default ``dirs`` is now the cwd-relative wave and country levels.

    **Override stays WHOLE-TABLE here** (@ligon, 2026-10-17).  The read-time
    merge, :meth:`lsms_library.country.Country.categorical_mapping`, row-unions
    the names in ``lsms_library.country._ADDITIVE_CATEGORICAL_TABLES``; this
    cascade does not.  Measured when the global rung was wired: the only table
    name a cascade call can newly reach is ``u``, and its three callers
    (Uganda, Mali, Malawi 2013-14) all resolve at their own country level, so
    whole-table override changes nothing they receive.

    Only the default ``fn`` has levels.  An explicit ``fn`` (none of the
    callers passes one) keeps the original single-file-per-rung behaviour.

    **The key is ``idxvars``, never a table's ``#+key:``** (GH #928).  A
    ``#+key:`` declaration is read by ``country._categorical_key_column``, the
    resolver behind the read-time callers; this cascade keys on what its
    caller names (default ``'Code'``), as it always has.

    ``tests/test_categorical_mapping_resolution.py`` pins all of the above.

    By default, searches for =tablename= in an orgfile
    'categorical_mapping.org'. But if fn is a path to a dta file instead,
    returns categories for tablename from the stata file.

    **A value column is REQUIRED for an org table** (GH #674).  The value
    columns are the keyword arguments other than ``df_data_grabber``'s own
    options (``convert_categoricals``, ``encoding``, ``missing_ok``) -- e.g.
    ``**{'Preferred Label': 'Preferred Label'}``.  A bare
    ``get_categorical_mapping(tablename=...)`` used to return an EMPTY dict
    (or an empty frame with ``asdict=False``), silently: ``df_data_grabber``
    got ``idxvars`` and no myvars, so every column but the key was dropped and
    every later lookup missed.  That is GhanaLSS "Trap 1"
    (``GhanaLSS/_/CONTENTS.org``), which shipped 100%-null columns three
    times.  It now raises :class:`TypeError` before any file is read, for
    either ``asdict``; :func:`code_label_map` is the ``Code -> Label`` lookup
    most bare callers wanted.  The ``.dta`` form needs no value column and is
    unaffected.
    """
    return _get_categorical_mapping(fn, tablename, idxvars, dirs, asdict, kwargs,
                                    use_packaged_org=False)


def _get_packaged_categorical_mapping(
        fn: str = 'categorical_mapping.org', tablename: str | None = None,
        idxvars: str = 'Code', dirs: list[str] = ['./', '../../_/'],
        asdict: bool = True, **kwargs: Any) -> dict[Any, Any] | pd.DataFrame | pd.Series:
    """Opt in to UTF-8 for the selected shipped Org file or unchanged mirror.

    Uses the same named cascade as :func:`get_categorical_mapping`. An explicit
    codec wins. Arbitrary directories and altered user files keep the old
    defaults, as do explicit alternative filenames and the binary reader.
    """
    return _get_categorical_mapping(fn, tablename, idxvars, dirs, asdict, kwargs,
                                    use_packaged_org=True)


def _get_categorical_mapping(
        fn: str, tablename: str | None, idxvars: str, dirs: list[str],
        asdict: bool, kwargs: dict[str, Any], *, use_packaged_org: bool
        ) -> dict[Any, Any] | pd.DataFrame | pd.Series:
    ext = Path(fn).suffix

    if ext.lower()=='.dta': # A stata file.
        cats = get_dataframe(fn,convert_categoricals=True,categories_only=True)
        if tablename is None:
            return cats
        else:
            return cats[tablename]

    if tablename is not None and not set(kwargs) - _GRABBER_OPTIONS:
        # The code_label_map hint fits only the key the caller named.
        if idxvars == 'Code':
            hint = (f"For a Code -> Label lookup use "
                    f"code_label_map({tablename!r}, dirs).")
        elif isinstance(idxvars, str):
            hint = (f"For a single-column lookup keyed by {idxvars!r} use "
                    f"code_label_map({tablename!r}, dirs, "
                    f"idxvars={idxvars!r}, value=<value column>).")
        else:
            hint = (f"If the table is keyed Code -> Label, use "
                    f"code_label_map({tablename!r}, dirs).")
        raise TypeError(
            f"get_categorical_mapping(tablename={tablename!r}) needs a value "
            f"column, e.g. **{{'Preferred Label': 'Preferred Label'}}; "
            f"without one it can only return an empty mapping (GH #674). "
            + hint)

    levels = fn == CATEGORICAL_MAPPING_FILE and tablename is not None
    rungs = _categorical_rungs(dirs) if levels else dirs
    exc: Exception = FileNotFoundError(f"no rungs to search: {dirs}")
    for k, d in enumerate(rungs):
        try:
            if d[-1]!="/": d+='/'
            if levels:
                path = categorical_level_table_file(d, tablename)
                if path is None:
                    raise KeyError(f'No table {tablename} at level {d}.')
            else:
                path = d+fn
            options = kwargs
            if use_packaged_org and levels and kwargs.get('encoding') is None:
                encoding = _named_packaged_org_encoding(path, d)
                if encoding is not None:
                    options = {**kwargs, 'encoding': encoding}
            try:
                df = df_data_grabber(path,idxvars,orgtbl=tablename,**options)
            except (KeyError, IndexError) as error:
                # A DECLARED zero-row table is not an absent one (GH #1036):
                # raise past this loop's KeyError handler instead of falling
                # through to a lower level.  Anything else re-raises as before.
                if tablename is not None:
                    _raise_if_declared_empty(path, tablename, d, rungs[k+1:],
                                             levels, fn, error,
                                             encoding=options.get('encoding'))
                raise
            # Columns only: a one-row table must stay a Series/frame, not
            # collapse to a scalar (GH #674).
            df = df.squeeze(axis=1)
            if asdict:
                return df.to_dict()
            else:
                return df
        except (FileNotFoundError,KeyError) as error:
            exc = error

    where = (f"{fn} or {CATEGORICAL_MAPPING_DIR}/*.org" if levels else fn)
    exc.add_note(f"No table {tablename} found in any file {where} in directories {rungs}.")
    raise exc


def code_label_map(tablename: str, dirs: list[str], value: str = 'Label',
                   idxvars: str = 'Code', fn: str = 'categorical_mapping.org',
                   dual_keys: bool = True) -> dict[Any, Any]:
    """Read a ``Code -> Label`` org table into a lookup dict.

    Prefer this over a bare ``get_categorical_mapping(tablename=...)``.

    **Why this exists.**  ``get_categorical_mapping`` passes ``idxvars='Code'``
    and, unless the caller supplies a value column as a keyword, no myvars --
    so ``df_data_grabber`` dropped the Label column and the squeeze returned an
    *empty dict*.  Every lookup against it then missed and silently yielded
    ``pd.NA``; the column simply came out 100% null.  Since GH #674 that bare
    call raises ``TypeError`` pointing here.

    That failure mode has bitten GhanaLSS three separate times:

      - GH #372 / #377 -- ``region_dict`` empty, every Region/Birthplace NA.
      - GH #348 -- the 1991-92 ``units`` decode, same root cause.
      - 1987-88 / 1988-89 / 1998-99 -- ``region``/``rural``/``relationship``
        all resolved to ``{}``, leaving ``cluster_features`` dead in three
        waves and the kinship columns of ``household_roster`` 100% null.

    **Key types.**  ``df_data_grabber`` stringifies the Code index via
    ``format_id``, so the natural keys are strings (``'1'``), while callers
    variously look up with ``int(value)`` or ``str(value)``.  Both historical
    bugs were partly key-type mismatches.  With ``dual_keys=True`` (the
    default) the result is keyed by *both* the string and the integer form of
    each numeric code, so a caller cannot get this wrong.  Non-numeric codes
    (e.g. a table's ``.`` -> ``None`` row) are kept under their string key.

    Returns ``{}`` if no level in *dirs* carries the table.  A level that
    DECLARES the table with zero data rows is not "absent": it raises
    :class:`EmptyCategoricalTableError` rather than falling through or
    returning ``{}`` (GH #1036).  Levels are resolved exactly as in
    :func:`get_categorical_mapping`: file or ``categorical_mapping/``
    directory, the cross-country level appended last, a within-level
    duplicate raising.
    """
    levels = fn == CATEGORICAL_MAPPING_FILE
    rungs = _categorical_rungs(dirs) if levels else list(dirs)
    for k, d in enumerate(rungs):
        if not d.endswith('/'):
            d += '/'
        try:
            if levels:
                # A conflict raises CategoricalMappingConflictError, which is
                # deliberately NOT caught here (GH #953).
                path = categorical_level_table_file(d, tablename)
                if path is None:
                    continue
            else:
                path = d + fn
            try:
                df = df_data_grabber(path, idxvars, orgtbl=tablename,
                                     **{value: value})
            except (KeyError, IndexError) as error:
                # GH #1036: a declared zero-row table raises
                # EmptyCategoricalTableError (a RuntimeError, so the handler
                # below does not swallow it) rather than falling through.
                _raise_if_declared_empty(path, tablename, d, rungs[k+1:],
                                         levels, fn, error)
                raise
        except (FileNotFoundError, KeyError, ValueError):
            continue
        out: dict[Any, Any] = {}
        for k, v in df[value].to_dict().items():
            if pd.isna(v):
                continue
            key = str(k).strip()
            out[key] = v
            if dual_keys:
                try:
                    out[int(key)] = v
                except (TypeError, ValueError):
                    pass
        return out
    return {}


def harmonized_unit_labels(fn: str = '../../_/unitlabels.csv', key: str = 'Code', value: str = 'Preferred Label') -> dict[Any, str]:
    unitlabels = pd.read_csv(fn)
    unitlabels.columns = [s.strip() for s in unitlabels.columns]
    unitlabels = unitlabels[[key,value]].dropna()
    unitlabels = unitlabels.set_index(key)

    return unitlabels.squeeze().str.strip().to_dict()


def harmonized_food_labels(fn: str = '../../_/food_items.org', key: str = 'Code', value: str = 'Preferred Label') -> dict[Any, str]:
    # Harmonized food labels
    food_items = pd.read_csv(fn,delimiter='|',skipinitialspace=True,converters={1:int,2:lambda s: s.strip()})
    food_items.columns = [s.strip() for s in food_items.columns]
    food_items = food_items[[key,value]].dropna()
    food_items = food_items.set_index(key)

    return food_items.squeeze().str.strip().to_dict()

def change_id(x: pd.DataFrame, fn: str | None = None, id0: str | None = None, id1: str | None = None, transform_id1: Any = None) -> pd.DataFrame:
    """Replace instances of id0 with id1.

    The identifier id0 is assumed to be unique.

    If mapping id0->id1 is not one-to-one, then id1 modified with
    suffixes of the form _%d, with %d replaced by a sequence of
    integers.
    """
    idx = x.index.names

    if fn is None:
        x = x.reset_index()
        if x['j'].dtype==float:
            x['j'].astype(str).apply(lambda s: s.split('.')[0]).replace('nan',pd.NA)
        elif x['j'].dtype==int:
            x['j'] = x['j'].astype(str)

        x = x.set_index(idx)

        return x

    # GH #810: read the crosswalk through the sanctioned reader (local ->
    # DVC blob cache rooted at ``countries_root()`` -> WB fallback), exactly
    # as the country-level copies in ``ghanalss.py`` / ``ghanasps.py`` /
    # ``ethiopia.py`` already do.  The former ``dvc.api.open(fn)`` fallback
    # carried no ``repo=``, so DVC resolved the repository from the CWD and
    # walked every ``*.dvc`` beneath it.
    id = get_dataframe(fn)

    id = id[[id0,id1]]

    for column in id:
        if id[column].dtype==float:
            id[column] = id[column].astype(str).apply(lambda s: s.split('.')[0]).replace('nan',pd.NA)
        elif id[column].dtype==int:
            id[column] = id[column].astype(str).replace('nan',pd.NA)
        elif id[column].dtype==object:
            id[column] = id[column].replace('nan',pd.NA)

    ids = dict(id[[id0,id1]].values.tolist())

    if transform_id1 is not None:
        ids = {k:transform_id1(v) for k,v in ids.items()}

    d = defaultdict(list)

    for k,v in ids.items():
        d[v] += [k]

    try:
        d.pop(np.nan)  # Get rid of nan key, if any
    except KeyError: pass

    updated_id = {}
    for k,v in d.items():
        if len(v)==1: updated_id[v[0]] = k
        else:
            for it,v_element in enumerate(v):
                updated_id[v_element] = '%s_%d' % (k,it)

    x = x.reset_index()
    x['j'] = x['j'].map(updated_id).fillna(x['j'])
    x = x.set_index(idx)

    assert x.index.is_unique, "Non-unique index."

    return x



def df_from_orgfile(orgfn: str | Path, name: str | None = None, set_columns: bool = True, to_numeric: bool = True, encoding: str | None = None) -> pd.DataFrame:
    """Extract the org table with name from the orgmode file named orgfn; return a pd.DataFrame.

    If name is None (the default), then we assume the orgtable is the very first
    thing in the file, with the possible exception of options (lines starting with #+).

    Raises :class:`KeyError` if *name* is given and absent (GH #461), and
    :class:`CategoricalMappingConflictError` if *orgfn* declares *name* more
    than once (case-insensitively, GH #1082).

    Note that we assume that cells with the string '---' should be null.

    Ethan Ligon                                                       March 2023
    """
    # Grab file as a list of strings
    with open(orgfn,'r',encoding=encoding) as f:
        contents = f.readlines()

    if name is None:
        # No table requested: the table is assumed to be the first thing in the
        # file (modulo leading #+ option lines).  This is the documented
        # default and the only case in which a missing #+name header is OK.
        start = 0
    else:
        # Get (0-based index, declared name) of matching #+name: lines
        # (case-insensitive, matching all_dfs_from_orgfile and load_categorical_level).
        target = name.strip().lower()
        matches = [
            (i, decl) for i, s in enumerate(contents)
            if (decl := _org_name_from_line(s)) is not None and decl.lower() == target
        ]
        if len(matches) == 0:
            # A specific table was requested but does not exist.  Do NOT silently
            # fall back to the first table in the file (GH #461): that silently
            # mis-maps (e.g. an absent harmonize_seed_crop returning the `u` units
            # table -> every crop labelled with a unit).  Raise a clear KeyError;
            # both df_data_grabber and get_categorical_mapping already catch it and
            # continue their search-path / add a contextual note.
            raise KeyError(f'No table named {name!r} in {orgfn}.')
        if len(matches) > 1:
            # Within-file duplicate #+name: (GH #1082): refuse loudly rather
            # than returning the first copy while all_dfs_from_orgfile kept
            # the last.  Checked before reading rows so an empty first copy
            # plus a populated second copy raises conflict, not empty-table.
            distinct = {decl for _, decl in matches}
            if len(distinct) == 1:
                detail = 'lines ' + ', '.join(str(idx + 1) for idx, _ in matches)
            else:
                detail = ', '.join(
                    f'{decl!r} at line {idx + 1}' for idx, decl in matches
                )
            raise CategoricalMappingConflictError(
                f"Table {name!r} is declared {len(matches)} times in {orgfn} "
                f"({detail}).  A file must declare a table name once (GH #1082)."
            )
        start = matches[0][0]

    # Advance to line that starts table
    i = start
    while contents[i].strip()[:2] == '#+': i +=1

    table =[]
    nextline = contents[i].strip()
    if set_columns and len(nextline) and nextline[0] == '|':
        columns = [s.strip() for s in nextline.split('|')[1:-1]]
        i+=1
        nextline = contents[i].strip()
    else:
        columns = None

    while len(nextline) and nextline[0] == '|':
        line = contents[i].strip()
        if line[-1] == '|' and  line[:2] != '|-':
            table.append([s.strip() for s in line.split('|')[1:-1]])
        i+=1
        try:
            nextline = contents[i].strip()
        except IndexError: # End of file?
            break

    df = pd.DataFrame(table,columns=columns)

    df = df.replace({'---':pd.NA})

    if to_numeric:
        # Try to convert columns to numeric types, but fail gracefully
        df = df.apply(_to_numeric)

    return df

def change_encoding(s: str, from_encoding: str, to_encoding: str = 'utf-8', errors: str = 'ignore') -> str:
    """
    Change encoding of a string s from_encoding to_encoding.

    For example, strings in data may be encoded in latin-1 or ISO-8859-1.
    We usually want utf-8.
    """
    return bytes(s,encoding=from_encoding).decode(to_encoding,errors=errors)

# ---------------------------------------------------------------------------
# L2 cache content-hash invalidation (v0.8.0)
# ---------------------------------------------------------------------------
# A harmonized parquet (L2-country ``var/{table}.parquet`` or L2-wave
# ``{wave}/_/{table}.parquet``) is stamped with a SHA-256 of everything
# that determines its *pre-finalize* contents.  On read, the stamp is
# recomputed and compared; a mismatch forces a rebuild from source.  See
# SkunkWorks/dvc_object_management.org ("v0.8.0 Roadmap") for the design
# and the converged decisions captured in its "Convergence" section.
#
# Bump LSMS_CACHE_SCHEMA when a LIBRARY-WIDE change to the *pre-write*
# extraction logic (Wave.grab_data / df_data_grabber / the parquet layout
# written by to_parquet) means existing parquets must be treated as stale
# even though their per-table source inputs are unchanged.  Do NOT bump
# for *post-read* transforms (Country._finalize_result, kinship expansion,
# canonical spellings, automatic categorical mappings, _join_v_from_sample)
# -- those re-run on every read and never touch the cached parquet.
# Bumped 1 -> 2 (GH #323): the grain-collapse audit.  Every L2-country parquet
# written before this bump was written POST-collapse by a build that could not
# report what it had destroyed, and carries no ``lsms_grain_audit`` stamp -- so
# on a warm cache the audit would never run and the fix would be invisible on
# exactly the machines where the bug is already baked in.  Bumping the schema
# makes those parquets stale, forcing one rebuild that audits and stamps them.
#
# Bumped 2 -> 3 (GH #323, SITE 2): the same argument, one site along.  A
# schema-2 ``cluster_features`` parquet was stamped by a build that audited only
# the DECLARED-index collapse; the household -> cluster projection in
# ``Wave.cluster_features`` was still unaudited, so its stamp is silent about a
# loss that had already happened by the time Site 1 ran.  Bump so those parquets
# rebuild once and carry an honest stamp.
#
# Bumped 3 -> 4 (GH #323, SITE 2, GPS): retiring the ``.mean()`` on
# Latitude/Longitude CHANGES RETURNED DATA -- a schema-3 ``cluster_features``
# parquet holds cluster *centroids* that core synthesised, where the current code
# returns a household's reported fix (Malawi 2013-14: 188 clusters).  It also
# carries an audit stamped before GPS was audited, so it under-reports.  Not a
# cosmetic bump: without it, a warm cache serves values this version would never
# compute.
#
# Bumped 4 -> 5 (GH #645): ``to_parquet`` no longer destroys the literal strings
# 'None' / 'nan' / '<NA>'.  The loss happened IN THE ACT OF WRITING, so every
# L2-wave and L2-country parquet on every existing machine already has the nulls
# baked in -- and the per-table input hashes are unchanged, so without this bump
# nothing rebuilds and the fix is invisible on exactly the machines where the
# corruption is already present.  This CHANGES RETURNED DATA (Guatemala
# individual_education 20,678 -> 29,527 rows), which is precisely why the
# rebuild must be forced rather than offered.
LSMS_CACHE_SCHEMA = 5

# Schema-metadata key under which the content hash is embedded.  Embedding
# (rather than a ``{parquet}.hash`` sidecar) means the hash rotates
# atomically with the parquet via os.replace, can never desync from its
# data, and is removed together with the parquet by ``cache clear``.
_CACHE_HASH_KEY = b"lsms_cache_hash"
# GH #2079 (ruling 2026-12-20): a script-path wave parquet carries the input
# key its LAUNCHING parent computed, so a direct Wave read can refuse output
# built before an upgrade.  Its own key, not ``lsms_cache_hash``: that one
# decides what the Country descent evicts (#479) and must keep doing so.
_WAVE_STAMP_KEY = b"lsms_wave_stamp"
# Parent -> child: JSON ``{"<Country>/<folder>/<table>": {"visits": {visit:
# key}, ...}}``.  ``to_parquet`` stamps only a write whose resolved path ends
# in one of those names, so a prerequisite or nested build is never mislabelled.
_WAVE_STAMP_ENV = "_LSMS_WAVE_STAMP"
# The same map for an in-process producer inside a launch (a test double of
# the launcher); a child process reads the environment instead.
_WAVE_STAMP_SCOPE = contextvars.ContextVar("lsms_wave_stamp_scope", default=None)


def _wave_stamp_for(fn) -> bytes | None:
    """The stamp a write to *fn* carries, or ``None`` (GH #2079)."""
    raw = _WAVE_STAMP_SCOPE.get() or os.environ.get(_WAVE_STAMP_ENV)
    if not raw:
        return None
    try:
        stamps = json.loads(raw)
    except ValueError:
        return None
    path = Path(fn)
    if (not isinstance(stamps, dict) or len(path.parts) < 4 or path.parent.name != "_"
            or path.suffix != ".parquet"):
        return None
    entry = stamps.get(f"{path.parts[-4]}/{path.parts[-3]}/{path.stem}")
    return None if not isinstance(entry, dict) else json.dumps(entry, sort_keys=True).encode()

# GH #323.  Schema-metadata key under which the grain-collapse audit is
# embedded, alongside the content hash and by the same argument (rotates
# atomically with the data; cannot desync; removed by ``cache clear``).
#
# WHY THIS EXISTS -- the mechanism that hid GH #323 for two closures:
# ``_normalize_dataframe_index`` collapses a non-unique declared index and can
# only detect that while it still holds the PRE-collapse frame.  The parquet it
# then writes is POST-collapse, so on every subsequent (warm) read the index is
# already unique, the ``not df.index.is_unique`` gate is False, and the warning
# is *structurally unable to fire*.  The bug hid behind the cache that the bug
# poisoned.  Persisting the audit here -- and re-emitting it on the warm read --
# is what makes the signal outlive the destruction it describes.
_GRAIN_AUDIT_KEY = b"lsms_grain_audit"

# GH #891.  Schema-metadata key under which the L2-country parquet records the
# wave set it was BUILT from, alongside the content hash and the grain audit,
# and by the same argument (rotates atomically with the data; cannot desync;
# removed by ``cache clear``).
#
# WHY THIS EXISTS -- single-wave and all-wave requests share one cache path
# (``var/{table}.parquet``) while ``Country._table_cache_hash`` used to fold the
# REQUESTED wave set into the hash, so alternating requests each graded the
# other's cache stale and rebuilt it.  The wave set could not simply be dropped
# from the hash: the parquet holds only the waves that were built, and nothing
# on the read path filters by wave, so a wave-independent hash with no coverage
# record would serve a one-wave parquet to an all-wave request.  This key is
# that coverage record, which is what lets the hash become wave-independent.
#
# It stores the waves BUILT, not the waves with rows.  A wave can legitimately
# contribute zero rows and be dropped during aggregation; deriving coverage from
# the frame's own ``t`` values would make such a wave permanently unsatisfiable
# and reintroduce the rebuild loop in a narrower case.
_CACHE_WAVES_KEY = b"lsms_cache_waves"

# GH #1045.  Schema-metadata key under which the build-time DATE-PARSE report
# (``datetime_parse.parse_datetime``) is embedded, beside the grain audit and by
# the same argument: the parse runs once, at the cold build, so without the
# stamp a warm read -- practically every read -- would never hear about a
# sentinel, an out-of-range component or an ambiguous day/month order (#323's
# lesson).  Replayed by ``datetime_parse.replay_datetime_audit``.
_DATETIME_AUDIT_KEY = b"lsms_datetime_audit"
_NIGERIA_W5_DATE_COLUMNS_KEY = b"lsms_nigeria_w5_date_columns_v1"
_MALI_PREPARED_CROP_MONTHS_KEY = b"lsms_mali_prepared_crop_months_v1"
_ETHIOPIA_PREPARED_CROP_MONTHS_KEY = b"lsms_ethiopia_prepared_crop_months_v1"

# GH #675.  Schema-metadata key under which a build records the ``dfs:``
# sub-frames it DROPPED (the GH #515 fallback), alongside the content hash and
# by the same argument (rotates atomically with the data; cannot desync;
# removed by ``cache clear``).
#
# WHY THIS EXISTS -- the content hash covers the inputs a build DECLARED, not
# what it managed to READ.  A secondary sub-df whose file could not be fetched
# is dropped softly (that is #515's whole point: a partial-data checkout must
# not hard-fail), so the parquet is written without the columns that sub-df
# alone supplied -- under a perfectly valid hash, which every later warm read
# grades ``fresh``.  CotedIvoire ``cluster_features`` was served without
# Latitude/Longitude that way.  This key is the evidence the hash cannot carry;
# ``Country._read_l2_country_cache`` and ``Wave.grab_data`` grade a parquet
# whose drops cost a REQUIRED column ``degraded``.  See
# ``country._degraded_cache_verdict``.
_BUILD_DROPS_KEY = b"lsms_build_drops"
_FOOD_ACQUIRED_DIRECT_EMPTY_WAVES_KEY = b"lsms_food_acquired_direct_empty_waves_v1"

# Extensions treated as survey source data when scanning script-path
# tables for literal file references.
_DATA_SUFFIXES = (".dta", ".csv", ".tab", ".dat", ".sav", ".txt", ".xlsx",
                  ".xls", ".parquet")

def cached_file_hash(path: str | Path) -> str | None:
    """SHA-256 hex digest of *path*'s bytes, or ``None`` if absent/unreadable.

    The name is historical -- this hashes content directly on every call.
    An earlier (path, mtime, size) memo was removed because it could miss
    an edit that lands within the filesystem's mtime granularity while
    keeping the file size constant (a same-length one-character change to
    a sidecar md5 or a YAML value).  The inputs hashed here are tiny
    (sidecars ~91 B; ``data_info.yml`` / wave modules a few KB), so a
    direct read is sub-millisecond and the memo bought almost nothing on
    the L2 read path while introducing a real correctness gap.
    """
    try:
        h = hashlib.sha256()
        with open(path, "rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                h.update(chunk)
        return h.hexdigest()
    except OSError:
        return None


def source_fingerprint(data_path: str | Path) -> str:
    """Fingerprint a survey source file for staleness hashing.

    Prefers the DVC sidecar (``{data_path}.dvc`` -- ~91 B carrying DVC's
    own md5 of the blob) so we never hash or download the multi-MB
    ``.dta``.  Falls back to hashing the local file content for untracked
    sources (a contributor mid-``dvc add``).  When neither exists the
    source is unverifiable and a ``missing:`` sentinel is returned so the
    composed hash still changes if the file later appears.
    """
    data_path = Path(data_path)
    sidecar = data_path.with_name(data_path.name + ".dvc")
    h = cached_file_hash(sidecar)
    if h is not None:
        return f"dvc:{data_path.name}:{h}"
    h = cached_file_hash(data_path)
    if h is not None:
        return f"raw:{data_path.name}:{h}"
    return f"missing:{data_path.name}"


def scan_script_data_refs(script_path: str | Path):
    """Yield data-file references that appear as *string literals* in a
    ``_/{table}.py`` script (e.g. ``'../Data/foo.dta'``).

    Uses ``ast`` so only genuine literals are picked up (not comments or
    expressions).  Dynamically-constructed paths are not discoverable;
    the script's own text is hashed separately, so a change to *which*
    file is read still busts the hash.  Only an out-of-band edit to a
    source that is BOTH undeclared AND referenced via a computed path
    escapes -- a documented limitation of script-path coverage.
    """
    try:
        src = Path(script_path).read_text(encoding="utf-8")
    except OSError:
        return
    try:
        tree = ast.parse(src)
    except SyntaxError:
        return
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            val = node.value
            if val.lower().endswith(_DATA_SUFFIXES):
                yield val


def _tmp_sibling(fn: Path) -> Path:
    """A collision-free temp path in the same directory as *fn*.

    Uses pid + a uuid4 so two threads in the same process (e.g. a
    ``Feature()`` fan-out wrapped in a ThreadPool) never share a temp
    name -- which would let one thread's cleanup unlink the other's
    in-flight write.  Same-dir keeps ``os.replace`` atomic (same fs).
    """
    return fn.with_name(f"{fn.name}.tmp.{os.getpid()}.{uuid.uuid4().hex[:12]}")


# Private child-to-parent handoff for an exact direct wave script invocation.
_WAVE_RESULT = "_LSMS_WAVE_RESULT"
_WAVE_RESULT_PARENT = "_LSMS_WAVE_RESULT_PARENT"
_WAVE_HANDOFF_PREFIX = ".lsms-wave-handoff-"


def _publish_parquet(tmp: Path, fn: Path) -> None:
    """Retain the selected producer result before another builder can evict it."""
    capture = os.getenv(_WAVE_RESULT)
    if capture and os.getenv(_WAVE_RESULT_PARENT) == str(os.getppid()):
        retained = Path(capture)
        if (retained.is_absolute() and retained.name == fn.name
                and retained.parent.parent == fn.absolute().parent
                and retained.parent.name.startswith(_WAVE_HANDOFF_PREFIX)):
            # Hold the exact completed file BEFORE creating the shared name.
            # Only certify the snapshot once ordinary publication has worked.
            # The caller owns this nonshared directory for the invocation.
            pending = _tmp_sibling(retained)
            try:
                try:
                    os.link(tmp, pending)
                except OSError:
                    # Some filesystems do not support hard links.
                    from shutil import copyfile
                    copyfile(tmp, pending)
                os.replace(tmp, fn)
                os.replace(pending, retained)
            finally:
                pending.unlink(missing_ok=True)
            return
    os.replace(tmp, fn)


def _atomic_write_table(table, fn: str | Path, *, capture_wave_result=False,
                        publish_prepared=None) -> None:
    """Write a pyarrow Table to *fn* via a temp file + ``os.replace``
    so concurrent readers never observe a torn parquet."""
    import pyarrow.parquet as pq
    fn = Path(fn)
    tmp = _tmp_sibling(fn)
    try:
        pq.write_table(table, str(tmp))
        if publish_prepared is not None:
            # The qualified publisher sees only complete, private serialized bytes.
            # It may keep the incumbent and leave our candidate unpromoted.
            publish_prepared(tmp, fn)
            tmp.unlink(missing_ok=True)
        elif capture_wave_result:
            _publish_parquet(tmp, fn)
        else:
            os.replace(tmp, fn)
    except BaseException:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise


class _CountryCacheFooter:
    """Read-only metadata for an already opened L2-country cache (#1748).

    Path-based wave/Make/build readers keep their existing policies. The
    country API readers instead grade, replay, and decode one descriptor.
    Use the existing metadata keys and preserve the path readers' handling
    of an absent footer, bad list/JSON shape, and missing legacy hash.
    """

    def __init__(self, stream):
        try:
            import pyarrow.parquet as pq
            self.metadata = pq.read_schema(stream).metadata or {}
        except Exception:
            self.metadata = {}
            self.parsed = False
        else:
            self.parsed = True

    def _country_hash_grade(self, expected_hash):
        if expected_hash is None:
            return "unverifiable"
        stored = self.metadata.get(_CACHE_HASH_KEY)
        if stored is None:
            return "legacy"
        if isinstance(stored, (bytes, bytearray)):
            stored = stored.decode()
        return "fresh" if stored == expected_hash else "stale"

    def _country_metadata_list(self, key):
        raw = self.metadata.get(key)
        if raw is None:
            return None
        # The existing date-audit reader treats invalid UTF-8 as invalid
        # JSON. For the other keys, UTF-8 errors remain policy failures.
        if key != _DATETIME_AUDIT_KEY and isinstance(raw, (bytes, bytearray)):
            raw = raw.decode()
        try:
            items = json.loads(raw.decode() if isinstance(raw, (bytes, bytearray)) else raw)
        except (ValueError, TypeError):
            return None
        return items if isinstance(items, list) else None

    def _country_coverage_manifest(self):
        waves = self._country_metadata_list(_CACHE_WAVES_KEY)
        return None if waves is None else [str(w) for w in waves]

    def _country_wave_columns(self):
        return _wave_column_schema.decode(self.metadata.get(_wave_column_schema.KEY))

    def _country_structurally_absent_waves(self):
        return _wave_column_schema.decode_absence(self.metadata.get(_wave_column_schema.ABSENT_KEY))

    def _country_empty_yaml_waves(self):
        return _wave_column_schema.decode_empty(self.metadata.get(_wave_column_schema.EMPTY_KEY))

    def _country_food_acquired_direct_empty_waves(self):
        try:
            waves = self._country_metadata_list(_FOOD_ACQUIRED_DIRECT_EMPTY_WAVES_KEY)
        except UnicodeDecodeError:
            return frozenset()
        if (not waves or not all(isinstance(w, str) and w for w in waves)
                or len(set(waves)) != len(waves)):
            return frozenset()
        return frozenset(waves)

    def _country_dropped_builds(self):
        return [d for d in self._country_metadata_list(_BUILD_DROPS_KEY) or () if isinstance(d, dict)] or None

    def _country_grain_stamp(self):
        return self._country_metadata_list(_GRAIN_AUDIT_KEY)

    def _country_datetime_stamp(self):
        return self._country_metadata_list(_DATETIME_AUDIT_KEY)

    def _wave_stamp(self):
        """The GH #2079 launch stamp as a dict, or ``None``."""
        raw = self.metadata.get(_WAVE_STAMP_KEY)
        try:
            stamp = json.loads(raw) if raw is not None else None
        except (ValueError, TypeError):
            return None
        return stamp if isinstance(stamp, dict) else None


def read_parquet_cache_hash(path: str | Path) -> str | None:
    """Return the embedded ``lsms_cache_hash`` from a parquet's schema
    metadata, or ``None`` for a legacy parquet / unreadable footer.

    Reads only the footer (``read_schema``), so cost is ~1 ms regardless
    of row count -- safe on the L2 read hot path.
    """
    try:
        import pyarrow.parquet as pq
        md = pq.read_schema(str(path)).metadata
    except (OSError, ArrowInvalid):
        return None
    except Exception:
        return None
    if not md:
        return None
    raw = md.get(_CACHE_HASH_KEY)
    if isinstance(raw, (bytes, bytearray)):
        return raw.decode()
    return raw


def read_parquet_grain_audit(path: str | Path) -> list[dict] | None:
    """Return the grain-collapse audit embedded in an L2 parquet (GH #323).

    A list of report dicts (see ``country._audit_index_collapse``), or ``None``
    when the parquet carries no stamp (written by a pre-#323 build, or by a
    build in which nothing was collapsed).

    Reads only the footer (``read_schema``), so cost is ~1 ms regardless of row
    count -- safe on the L2 warm-read hot path, which is the whole point: this
    is what lets a warm read re-emit a warning about a destruction that happened
    during some *earlier* cold build.
    """
    try:
        import pyarrow.parquet as pq
        md = pq.read_schema(str(path)).metadata
    except (OSError, ArrowInvalid):
        return None
    except Exception:
        return None
    if not md:
        return None
    raw = md.get(_GRAIN_AUDIT_KEY)
    if raw is None:
        return None
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode()
    try:
        reports = json.loads(raw)
    except (ValueError, TypeError):
        return None
    return reports if isinstance(reports, list) else None


_MISSING_CODE_AUDIT_KEY = b"lsms_missing_code_audit"


def _missing_code_audit_for(fn: Path) -> list[dict] | None:
    """The missing-code stamp for a parquet written at ``fn`` (GH #1983):
    ``{C}/{wave}/_/{t}.parquet``, ``{C}/var/{t}.parquet``, or a country
    script's private output ``{C}/var/.lsms-country-script-*/{t}.parquet``.

    Read from the path's tail, not relative to ``data_root()``: a private
    build root (a prepared make transaction) holds the same layout.  ``{C}``
    must be a country of the config tree.
    """
    path = Path(os.path.abspath(fn))
    parts, table = path.parts, path.stem
    if len(parts) >= 3 and parts[-2] == 'var':
        country, wave = parts[-3], None
    elif (len(parts) >= 4 and parts[-3] == 'var'
          and parts[-2].startswith(_COUNTRY_SCRIPT_PREFIX)):
        country, wave = parts[-4], None
    elif len(parts) >= 4 and parts[-2] == '_':
        country, wave = parts[-4], parts[-3]
    else:
        return None
    try:
        if not (countries_root() / country / '_').is_dir():
            return None
    except OSError:
        return None
    from .missing_codes import audit_for_write
    return audit_for_write(country, table, wave) or None


def read_parquet_missing_code_audit(path: str | Path) -> list[dict] | None:
    """The ``lsms_missing_code_audit`` stamp of a parquet, or None (GH #1983)."""
    try:
        import pyarrow.parquet as pq
        md = pq.read_schema(str(path)).metadata or {}
    except (OSError, ValueError, ArrowInvalid):
        return None
    raw = md.get(_MISSING_CODE_AUDIT_KEY)
    if not raw:
        return None
    from .missing_codes import decode_audit
    return decode_audit(raw)


def read_parquet_datetime_audit(path: str | Path) -> list[dict] | None:
    """Return the date-parse report embedded in an L2 parquet (GH #1045), or
    ``None`` when it carries none.  Footer-only read (~1 ms), like
    :func:`read_parquet_grain_audit`."""
    try:
        import pyarrow.parquet as pq
        md = pq.read_schema(str(path)).metadata
    except Exception:
        return None
    raw = (md or {}).get(_DATETIME_AUDIT_KEY)
    if raw is None:
        return None
    try:
        reports = json.loads(raw.decode() if isinstance(raw, (bytes, bytearray)) else raw)
    except (ValueError, TypeError):
        return None
    return reports if isinstance(reports, list) else None


def read_parquet_cache_waves(path: str | Path) -> list[str] | None:
    """Return the wave-coverage manifest embedded in an L2-country parquet
    (GH #891), or ``None`` when the parquet carries no stamp (written by a
    pre-#891 build).

    The list is the waves the parquet was BUILT from -- see ``_CACHE_WAVES_KEY``
    for why that is not the same as the waves present in its ``t`` level.

    Reads only the footer (``read_schema``), so cost is ~1 ms regardless of row
    count -- safe on the L2 warm-read hot path.
    """
    try:
        import pyarrow.parquet as pq
        md = pq.read_schema(str(path)).metadata
    except (OSError, ArrowInvalid):
        return None
    except Exception:
        return None
    if not md:
        return None
    raw = md.get(_CACHE_WAVES_KEY)
    if raw is None:
        return None
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode()
    try:
        waves = json.loads(raw)
    except (ValueError, TypeError):
        return None
    if not isinstance(waves, list):
        return None
    return [str(w) for w in waves]


def read_parquet_build_drops(path: str | Path) -> list[dict] | None:
    """Return the dropped-sub-df record embedded in an L2 parquet (GH #675),
    or ``None`` when the build that wrote it dropped nothing.

    Each entry is one sub-df the GH #515 fallback dropped: ``wave``, ``sub``,
    ``file`` (relative to the countries root), ``kind`` (``unavailable`` or
    ``config``), ``cause`` (``None``, ``missing-column`` or
    ``no-such-source``), ``error``, and ``missing_required`` /
    ``missing_optional`` (the declared columns that sub-df alone would have
    supplied; ``missing_optional`` is absent from first-pass stamps).
    Footer-only read (~1 ms), safe on the warm-read hot path.
    """
    try:
        import pyarrow.parquet as pq
        md = pq.read_schema(str(path)).metadata
    except Exception:
        return None
    if not md:
        return None
    raw = md.get(_BUILD_DROPS_KEY)
    if raw is None:
        return None
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode()
    try:
        drops = json.loads(raw)
    except (ValueError, TypeError):
        return None
    if not isinstance(drops, list):
        return None
    return [d for d in drops if isinstance(d, dict)] or None


def cache_freshness(path: str | Path, expected_hash: str | None) -> str:
    """Classify an L2 parquet against the expected content hash.

    Returns one of:

    - ``'unverifiable'`` -- *expected_hash* is None (inputs couldn't be
      enumerated); preserve the v0.7.0 "read if present" behavior (no
      regression).
    - ``'fresh'`` -- stored hash matches expected.
    - ``'legacy'`` -- parquet predates hashing (no stored hash);
      trust-once, caller should re-stamp so the next read is guarded.
    - ``'stale'`` -- stored hash present and differs -> rebuild.
    """
    if expected_hash is None:
        return "unverifiable"
    stored = read_parquet_cache_hash(path)
    if stored is None:
        return "legacy"
    return "fresh" if stored == expected_hash else "stale"


def read_parquet_make_inputs(path: str | Path, *, _with_presence=False):
    """Declared-input witness for direct Make reuse (GH1288); footer only."""
    result, present = None, False
    try:
        import pyarrow.parquet as pq
        md = pq.read_schema(str(path)).metadata or {}
        present = b'lsms_make_inputs' in md
        value = json.loads(md[b'lsms_make_inputs'])
        if (isinstance(value, dict) and set(value) == {'sources', 'tables'}
                and all(isinstance(part, dict)
                        and all(isinstance(k, str) and isinstance(v, str)
                                for k, v in part.items()) for part in value.values())):
            result = value
    except (OSError, ValueError, KeyError, TypeError, ArrowInvalid):
        pass
    return (result, present) if _with_presence else result


def stamp_parquet_hash(path: str | Path, expected_hash: str | None, *,
                       cache_waves: list[str] | None = None,
                       make_inputs: dict | None = None,
                       grain_audit: list[dict] | None = None,
                       datetime_audit: list[dict] | None = None,
                       build_drops: list[dict] | None = None,
                       _nigeria_w5_date_columns: bytes | None = None,
                       _mali_prepared_crop_months: bytes | None = None,
                       _ethiopia_prepared_crop_months: bytes | None = None) -> bool:
    """Best-effort: embed *expected_hash* into an existing parquet's
    schema metadata via an atomic rewrite.

    Used for trust-once-then-stamp migration of legacy / script-written
    parquets so subsequent reads are guarded.  Never raises; returns
    ``True`` on success (or when the stamp is already present).

    ``cache_waves`` is explicit producer coverage, never inferred from rows.
    The isolated Make transaction supplies it only AFTER verifying its inputs
    and output (GH1288 repair ledger §4). Other callers retain the old behavior.
    Arrow/pandas metadata and all audit stamps are retained verbatim.
    ``make_inputs`` similarly records verified declared prerequisite/source
    fingerprints, because a selected-table hash need not fold Other tables.
    Optional audit records carry the verified producer's input evidence when
    the native country builder did not relay its wave subprocesses' footers.
    No DataFrame is serialized here; raw payload, attrs and other metadata stay.
    """
    if expected_hash is None:
        return False
    # Cheap writability probe first: on a read-only cache (pip install,
    # Savio Lustre) the rewrite can never succeed, so skip the expensive
    # full read_table and bail immediately.
    try:
        if not os.access(Path(path).parent, os.W_OK):
            return False
    except OSError:
        return False
    try:
        import pyarrow.parquet as pq
        table = pq.read_table(str(path))
        md = dict(table.schema.metadata or {})
        coverage = (json.dumps([str(w) for w in cache_waves]).encode()
                    if cache_waves is not None else None)
        inputs = (json.dumps(make_inputs, sort_keys=True).encode()
                  if make_inputs is not None else None)
        audits = {key: json.dumps(value).encode() for key, value in (
            (_GRAIN_AUDIT_KEY, grain_audit), (_DATETIME_AUDIT_KEY, datetime_audit),
            (_BUILD_DROPS_KEY, build_drops)) if value is not None}
        if _nigeria_w5_date_columns is not None:
            audits[_NIGERIA_W5_DATE_COLUMNS_KEY] = _nigeria_w5_date_columns
        if _mali_prepared_crop_months is not None:
            audits[_MALI_PREPARED_CROP_MONTHS_KEY] = _mali_prepared_crop_months
        if _ethiopia_prepared_crop_months is not None:
            audits[_ETHIOPIA_PREPARED_CROP_MONTHS_KEY] = _ethiopia_prepared_crop_months
        if (md.get(_CACHE_HASH_KEY) == expected_hash.encode()
                and (coverage is None or md.get(_CACHE_WAVES_KEY) == coverage)
                and (inputs is None or md.get(b'lsms_make_inputs') == inputs)
                and all(md.get(key) == value for key, value in audits.items())):
            return True
        md[_CACHE_HASH_KEY] = expected_hash.encode()
        # A new stamp does not prove what the actual per-wave producer emitted.
        md.pop(_wave_column_schema.KEY, None)
        md.pop(_wave_column_schema.WAVE_KEY, None)
        md.pop(_wave_column_schema.EMPTY_KEY, None)
        md.pop(_wave_column_schema.ABSENT_KEY, None)
        if coverage is not None:
            md[_CACHE_WAVES_KEY] = coverage
        if inputs is not None:
            md[b'lsms_make_inputs'] = inputs
        if _nigeria_w5_date_columns is None:
            # This is an actual rewrite, not the early same-file no-op.
            # A generic writer cannot carry an earlier W5 shape assertion
            # to its new candidate, even under the same generation.
            md.pop(_NIGERIA_W5_DATE_COLUMNS_KEY, None)
        md.update(audits)
        table = table.replace_schema_metadata(md)
        _atomic_write_table(table, path)
        return True
    except (OSError, ArrowInvalid):
        return False
    except Exception:
        return False


_COUNTRY_SCRIPT_MARKER = b"# LSMS_COUNTRY_FALLBACK: owned-output-v1"
_COUNTRY_SCRIPT_OUTPUT = "--lsms-country-script-output"
_COUNTRY_SCRIPT_PREFIX = ".lsms-country-script-"


def country_script_output(canonical: str, argv: list[str]) -> str:
    """A standalone country compiler's explicit parent-owned output slot.

    A normal direct or Make invocation still writes the usual relative path
    through to_parquet. Only the selected producer receives this argument.
    """
    if argv[1:2] != [_COUNTRY_SCRIPT_OUTPUT]:
        return canonical
    if len(argv) != 3:
        raise ValueError(f"{_COUNTRY_SCRIPT_OUTPUT} requires exactly one destination")
    selected = Path(argv[2])
    if (not selected.is_absolute() or selected.name != Path(canonical).name
            or not selected.parent.name.startswith(_COUNTRY_SCRIPT_PREFIX)):
        raise ValueError(f"Invalid {_COUNTRY_SCRIPT_OUTPUT} destination")
    return argv[2]


def to_parquet(df: pd.DataFrame, fn: str | Path, index: bool = True, absolute_path: bool = False, cache_hash: str | None = None, grain_audit: list[dict] | None = None, cache_waves: list[str] | None = None, datetime_audit: list[dict] | None = None, build_drops: list[dict] | None = None, missing_code_audit: list[dict] | None = None,
               *, _food_acquired_direct_empty_waves: list[str] | None = None,
               _publish_prepared_country=None,
               _country_wave_columns: dict[str, list[str]] | None = None,
               _country_empty_yaml_waves: dict | None = None,
               _country_structurally_absent_waves: list[str] | None = None,
               _yaml_wave_columns: dict | None = None) -> pd.DataFrame:
    """
    Write df to parquet file fn.

    Parquet (pyarrow) is slightly more picky about data types and layout than is pandas;
    here we fix some possible problems before calling pd.DataFrame.to_parquet.

    The write is atomic: data is written to a PID-temp file and then
    ``os.replace``-d into place, so a concurrent reader (multiple agents
    share the cache root) never observes a half-written parquet.

    Parameters
    ----------
    absolute_path : bool, default False
        If True, skip the call-stack-inspecting :func:`_resolve_data_path`
        rewrite and use ``fn`` verbatim.  Intended for library callers
        (not wave/country scripts) that build an absolute path themselves
        and don't want the caller-inference heuristic to run.
    cache_hash : str | None, default None
        If given, embed this string under ``lsms_cache_hash`` in the
        parquet's schema metadata.  Used by the L2 cache layer to stamp a
        content hash for staleness detection (see :func:`cache_freshness`).
        ``None`` omits the key. This is the usual Wave-script output,
        which is not stamped upon read; a scoped producer can instead
        supply its own verified input key at publication.
    grain_audit : list[dict] | None, default None
        If given, embed this grain-collapse audit under ``lsms_grain_audit``
        (GH #323) so a warm read can re-emit a warning about rows destroyed
        during the cold build that produced this parquet.  See
        :func:`read_parquet_grain_audit`.
    cache_waves : list[str] | None, default None
        If given, embed this wave-coverage manifest under
        ``lsms_cache_waves`` (GH #891) -- the waves this parquet was BUILT
        from, which is what lets a later request for a subset of them be
        served from this file instead of rebuilding.  See
        :func:`read_parquet_cache_waves`.
    datetime_audit : list[dict] | None, default None
        If given, embed this date-parse report under ``lsms_datetime_audit``
        (GH #1045).  A wave SCRIPT passes
        ``datetime_reports(country, table)`` here: it runs in a ``make``
        subprocess, so the stamp it writes is the only way its report reaches
        the parent and every later warm read.
    build_drops : list[dict] | None, default None
        If given, embed the ``dfs:`` sub-frames this build DROPPED under
        ``lsms_build_drops`` (GH #675), so a warm read can tell a degraded
        build from a complete one.  See :func:`read_parquet_build_drops`.
    """
    if not absolute_path:
        fn = _resolve_data_path(fn)
    if len(df.shape)==0: # A series?  Need a dataframe.
        df = pd.DataFrame(df)

    # Can't mix types of category labels.
    for col in df:
        if df[col].dtype == 'category':
            cats = df[col].cat.categories
            if str in [type(x) for x in cats]: # At least some categories are strings...
                df[col] = df[col].cat.rename_categories(lambda x: str(x))

    # Pyarrow can't deal with mixes of types in columns of type object -- a
    # genuinely mixed object column still raises ArrowTypeError under
    # pandas 3.0 / pyarrow 23 ("Expected bytes, got a 'float' object"), so
    # this guard is still load-bearing.  Just convert them all to str.
    #
    # GH #645: capture the null mask BEFORE ``astype(str)``.  The previous
    # implementation stringified first and then tried to recover the nulls
    # with ``.replace({'nan': None, 'None': None, '<NA>': None})`` -- but
    # once a genuine missing has become the three characters ``nan`` it is
    # indistinguishable from a legitimate value that spells ``nan``, and the
    # recovery therefore deleted real data.  ``None`` was the canonical
    # library label for "no education" (see harmonize_education.org), so
    # every such person was nulled on write and then removed outright by
    # ``_finalize_result``'s ``dropna(how='all')`` -- 8,849 rows (30%) of
    # Guatemala's individual_education, 5,328 of Tajikistan's, 242 of
    # Ethiopia's.  Masking after the cast is information-preserving: only
    # cells that were *actually* missing become null.
    #
    # GH #2012 / #2083: an object column whose observed values are all bools,
    # or all real numbers, is not a mixed one -- typically a typed column
    # joined onto rows that lack it, or a numeric column whose labelled
    # missing codes the GH #1983 decode turned into nulls (Mali's EHCVM GPS).
    # Bools are stored as ``boolean``, integers as ``Int64``, and floats (or
    # ints mixed with floats) as ``float64``, so a cached read gives what an
    # uncached one does, nulls included, instead of the text 'True' or
    # '14.66'.  A column holding STRINGS ('True', '3') is text and stays text;
    # so does an index level, a column with no observed value, and a number
    # the dtype cannot hold exactly (an int past int64, or past 2**53 beside
    # floats).
    idxnames = df.index.names
    all = df.reset_index()
    n_index = all.shape[1] - df.shape[1]
    for k, column in enumerate(all):
        if all[column].dtype=='O':
            na = all[column].isna()
            # NaT in an object column can affect infer_dtype even with
            # skipna=True. Classify the same observed cells we will store.
            kind = (pd.api.types.infer_dtype(all[column][~na], skipna=False)
                    if k >= n_index else None)
            if kind == 'boolean':
                all[column] = all[column].mask(na, pd.NA).astype('boolean')
                continue
            if kind in ('integer', 'floating', 'mixed-integer-float'):
                vals = all[column].to_numpy(dtype=object, copy=True)
                vals[na.to_numpy()] = None
                try:
                    if kind == 'integer':
                        cast = pd.array(vals, dtype='Int64')
                        exact = True
                    else:
                        vals[na.to_numpy()] = np.nan
                        cast = vals.astype('float64')
                        observed = ~na.to_numpy()
                        if kind == 'mixed-integer-float':
                            # NumPy equality promotes a large integer to the
                            # rounded float it is meant to check. Python int
                            # and float compare without that loss (#2083).
                            exact = not any(
                                float(y) != (int(x) if isinstance(x, np.integer) else x)
                                for x, y in zip(vals[observed], cast[observed])
                            )
                        else:
                            exact = bool((cast[observed] == vals[observed]).all())
                except (OverflowError, TypeError, ValueError):
                    exact = False
                if exact:
                    all[column] = cast
                    continue
            all[column] = all[column].astype(str).astype('string[pyarrow]').mask(na)
    if index:
        resolved_idxnames = []
        for i, name in enumerate(idxnames):
            if name is not None:
                resolved_idxnames.append(name)
            else:
                resolved_idxnames.append(all.columns[i])
        df = all.set_index(resolved_idxnames)
        df.index.names = idxnames
    else:
        df = all

    fn = Path(fn)
    if missing_code_audit is None:
        # GH #1983: a write collects the reports of the reads behind it.  A
        # wave script in a make child has no other way to hand them over.
        missing_code_audit = _missing_code_audit_for(fn)
    wave_stamp = _wave_stamp_for(fn)
    if (cache_hash is not None or grain_audit or cache_waves is not None
            or datetime_audit or build_drops or _food_acquired_direct_empty_waves
            or missing_code_audit or wave_stamp):
        import pyarrow as pa
        table = pa.Table.from_pandas(df, preserve_index=index)
        md = dict(table.schema.metadata or {})
        if cache_hash is not None:
            md[_CACHE_HASH_KEY] = cache_hash.encode()
        if wave_stamp:
            md[_WAVE_STAMP_KEY] = wave_stamp
        if grain_audit:
            # GH #323: carry the collapse report with the data it describes,
            # so the warm read can re-emit it (the pre-collapse frame that
            # proved the loss is long gone by then).
            md[_GRAIN_AUDIT_KEY] = json.dumps(grain_audit).encode()
        if cache_waves is not None:
            # GH #891: carry the wave coverage with the data, so a request for
            # a subset of these waves is a hit rather than a rebuild.
            md[_CACHE_WAVES_KEY] = json.dumps([str(w) for w in cache_waves]).encode()
        if datetime_audit:
            # GH #1045: the build-time date-parse report rides with the data.
            md[_DATETIME_AUDIT_KEY] = json.dumps(datetime_audit, default=str).encode()
        if build_drops:
            # GH #675: carry what the build could NOT read with what it wrote.
            md[_BUILD_DROPS_KEY] = json.dumps(build_drops, default=str).encode()
        if missing_code_audit:
            # GH #1983: the decoded missing-value codes ride with the data.
            md[_MISSING_CODE_AUDIT_KEY] = json.dumps(missing_code_audit, default=str).encode()
        if (_yaml_wave_columns and cache_hash is not None and cache_waves is None
                and not build_drops
                and _yaml_wave_columns.get('columns') == df.columns.tolist()):
            md[_wave_column_schema.WAVE_KEY] = json.dumps(_yaml_wave_columns).encode()
        if (_country_wave_columns and cache_hash is not None and cache_waves
                and not build_drops
                and _country_wave_columns.keys() <= set(map(str, cache_waves))):
            md[_wave_column_schema.KEY] = json.dumps(_country_wave_columns).encode()
        if (_country_empty_yaml_waves and cache_hash is not None and cache_waves
                and not build_drops
                and _country_empty_yaml_waves['waves'].keys() <= set(map(str, cache_waves))):
            md[_wave_column_schema.EMPTY_KEY] = json.dumps(_country_empty_yaml_waves).encode()
        if (_country_structurally_absent_waves and _country_wave_columns
                and cache_hash is not None and cache_waves and not build_drops
                and set(_country_structurally_absent_waves) <= set(map(str, cache_waves))):
            md[_wave_column_schema.ABSENT_KEY] = json.dumps(_country_structurally_absent_waves).encode()
        if _food_acquired_direct_empty_waves:
            # Only the ordinary Country wave publisher supplies this receipt.
            md[_FOOD_ACQUIRED_DIRECT_EMPTY_WAVES_KEY] = json.dumps(
                _food_acquired_direct_empty_waves).encode()
        table = table.replace_schema_metadata(md)
        # A metadata rewrite of an old cache is not a producer handoff.
        _atomic_write_table(table, fn, capture_wave_result=True,
                            **({'publish_prepared': _publish_prepared_country}
                               if _publish_prepared_country is not None else {}))
    else:
        tmp = _tmp_sibling(fn)
        try:
            df.to_parquet(tmp, engine='pyarrow', index=index)
            _publish_parquet(tmp, fn)
        except BaseException:
            try:
                tmp.unlink()
            except OSError:
                pass
            raise

    return df

from collections import UserDict

class RecursiveDict(UserDict):
    """Dict whose ``__getitem__`` transitively dereferences chained values.

    Used to collapse household-ID rewrite chains like ``A → B → C`` into
    a single lookup: ``RecursiveDict({'A': 'B', 'B': 'C'})['A'] == 'C'``.
    Keys that are not themselves values are returned unchanged.  Its keys
    are ``(wave, id)`` pairs, so a chain here crosses WAVES (the
    ``panel_ids`` record); it is NOT how :func:`id_walk` applies a wave's
    ``updated_ids`` map, which is a single-pass rename within one wave
    (GH #1245).  See the "Panel ID Transitive Chains" section of
    ``CLAUDE.md``.
    """
    def __init__(self,*arg,**kw):
      super(RecursiveDict, self).__init__(*arg, **kw)

    def __getitem__(self,k):
        try:
            while True:
                k = UserDict.__getitem__(self,k)
        except KeyError:
            return k

def format_id(id: Any, zeropadding: int = 0) -> str | None:
    """Canonical string form for a household, cluster, or person ID.

    Accepts either a numeric value (int, float, numpy scalar) or a
    string and returns a clean string suitable for use as a DataFrame
    index level. Used pervasively by :func:`df_data_grabber` when
    building the canonical ``(t, v, i, pid)`` index, and applied
    automatically to every ``idxvars`` entry (but NOT to ``myvars`` —
    see ``CLAUDE.md`` "``format_id`` and Numeric myvars").

    Rules:

    - Missing or empty input (``NaN``, ``None``, ``""``, ``"."``)
      returns ``None``.
    - Numeric input is cast to int then formatted as a decimal string.
      Float inputs lose their ``.0`` suffix; ``123.0`` → ``"123"``.
    - String input has surrounding whitespace removed.  A trailing
      ``.xxx`` decimal suffix is stripped *only* when the whole
      pre-decimal-point string is numeric (``"123.0"`` → ``"123"``,
      ``"-45.00"`` → ``"-45"``); arbitrary strings with internal or
      trailing periods (``"Mr."``, ``"Citrus, etc."``,
      ``"Coca-Cola, Inc."``) are passed through unchanged.  Leading
      zeros are preserved.
    - The result is left-padded with zeros to ``zeropadding`` width,
      so ``format_id(1, zeropadding=3)`` returns ``"001"``. Pass
      ``0`` (the default) to skip padding.

    Note
    ----
    The numeric-only decimal-strip is narrower than the historic
    ``s.split('.')[0]`` behaviour, which silently truncated any string
    containing a period.  See GH #222 for the regression that motivated
    the narrower form (Malawi ``harmonize_food`` labels ending in
    ``"etc."`` were having the trailing period dropped, breaking the
    rename against data that retained it).

    Parameters
    ----------
    id : Any
        The raw identifier. Typical inputs: a Stata numeric variable
        that should end up as a string index, or a pandas Series
        value during row-wise formatting.
    zeropadding : int, optional
        Target width for zero-padding. Defaults to 0 (no padding).

    Returns
    -------
    str or None
        The canonical string form, or ``None`` for missing/empty
        input.

    Examples
    --------
    >>> format_id(123)
    '123'
    >>> format_id(1, zeropadding=3)
    '001'
    >>> format_id("456.0")
    '456'
    >>> format_id("  007 ")
    '007'
    >>> format_id("-45.00")
    '-45'
    >>> format_id("Citrus, naartje, orange, etc.")
    'Citrus, naartje, orange, etc.'
    >>> format_id("Mr.")
    'Mr.'
    >>> format_id("123.abc")
    '123.abc'
    >>> format_id(float("nan"))
    >>> format_id("")
    """
    if pd.isnull(id) or id in ['','.']: return None

    try:  # If numeric, return as string int
        return ('%d' % id).zfill(zeropadding)
    except TypeError:  # Not numeric
        s = id.strip()
        # Strip a trailing ``.xxx`` decimal suffix only when the string
        # represents a stringified-numeric (``"123.0"``, ``"-45.00"``).
        # Arbitrary labels with internal or trailing periods are left
        # alone; see GH #222.
        if '.' in s:
            head, _, tail = s.partition('.')
            if head.lstrip('-').isdigit() and tail.isdigit():
                s = head
        return s.zfill(zeropadding)
    except ValueError:
        return None

def update_id(d: dict[str, str], id_splits: dict[str, int]) -> tuple[dict[str, str], dict[str, int]]:
    '''
    Update the dictionary d, which maps old ids to new ids, splits are followed by underscore ('_').
    For example:
        old_to_new_ids = {
                            'A': 'X',
                            'B': 'Y',
                            'C': 'X',
                            'D': 'Z',
                            'E': 'Y'
                        }
    would be updated to:
        updated_ids = {'A': 'X', 'C': 'X_1', 'B': 'Y', 'E': 'Y_1', 'D': 'Z'}
    '''
    D_inv = {}
    for k, v in d.items():
        if v not in D_inv:
            D_inv[v] = [k]
        else:
            D_inv[v].append(k)

    # GH #504: a minted suffix ``k_N`` must never equal an id a real household
    # already holds -- a target value carried forward into this wave
    # (``d.values()``) or one already emitted in this call.  The old code minted
    # ``k_N`` from a per-base counter that could re-use a *live* suffix (a
    # ``previous_i`` carried forward as ``k_N``), silently collapsing two
    # distinct lineages onto one canonical id (60 such collisions in Malawi
    # 2019-20; they propagate to anthropometry/sample/plot_features via the
    # groupby().first() collapse).  Guard the mint by bumping past any clash.
    # Single-source and ``it == 0`` passes are unchanged, so non-colliding
    # households keep their original ids (byte-stable for healthy panels).
    live = set(d.values())
    emitted = set()

    updated_id = {}
    for k, v in D_inv.items():
        if len(v)==1:
            updated_id[v[0]] = k
            id_splits[k] = 0
            emitted.add(k)
        else:
            for it,v_element in enumerate(v):
                if it == 0:
                    cand = k
                else:
                    split = id_splits.get(k, 0) + it
                    cand = '%s_%d' % (k, split)
                    while cand in live or cand in emitted:
                        split += 1
                        cand = '%s_%d' % (k, split)
                updated_id[v_element] = cand
                emitted.add(cand)
            id_splits[k] = id_splits.get(k, 0)+len(v)-1

    return updated_id, id_splits


def panel_ids(Waves: dict[str, Any] | pd.DataFrame) -> tuple[RecursiveDict, dict[str, dict[str, str]]]:
    '''
    Input: DataFrame with a MultiIndex that includes a level named 't' representing the wave and 'i' current househod ID'
            And single 'previous_i' column as the previous household ID.
    Output: Wave-specific panel id mapping dictionaires and a recursive dictionary of tuple of (wave, household identifiers)
    '''
    if isinstance(Waves, dict):
        dfs = []
        for wave_year, wave_info in Waves.items():
            if not wave_info:
                continue  # skip empty entries

            file_path = f"../{wave_year}/Data/{wave_info[0]}"
            if isinstance(wave_info[1], list):
                columns = wave_info[1]
            else:
                columns = [wave_info[1], wave_info[2]]

            df = get_dataframe(file_path)[columns].copy()

            # Process mapping when recent_id is a list (list-based mapping)
            if isinstance(wave_info[1], list): #tanzania
                df = wave_info[2](df, wave_info[1])
            else:
                df[wave_info[1]] = df[wave_info[1]].apply(format_id)
                df[wave_info[2]] = df[wave_info[2]].apply(format_id)
                # If a transformation function is provided (tuple length 4), apply it to the old_id column
                if len(wave_info) == 4:
                    df[wave_info[2]] = df[wave_info[2]].apply(wave_info[3])
                df['t'] = wave_year
                df = df.rename(columns={wave_info[1]: 'i', wave_info[2]: 'previous_i'})
                df = df.set_index(['t', 'i'])[['previous_i']]
            dfs.append(df)
        panel_ids_df = pd.concat(dfs, axis=0)
    else:
        # If Waves is not a dictionary, assume it's a DataFrame
        panel_ids_df = Waves.copy()

    updated_wave = {}
    check_id_split = {}
    sorted_waves = sorted(panel_ids_df.index.get_level_values('t').unique())
    recursive_D = RecursiveDict()
    for wave_year in sorted_waves:
        df = panel_ids_df[panel_ids_df.index.get_level_values('t') == wave_year].copy().reset_index()
        wave_matches = df[['i', 'previous_i']].dropna().set_index('i')['previous_i'].to_dict()
        previous_wave = sorted_waves[sorted_waves.index(wave_year) - 1] if sorted_waves.index(wave_year) > 0 else None
        if previous_wave:
            previous_wave_matches = updated_wave[previous_wave]
            # update the current wave matches dictionary values to the previous wave matches
            wave_matches = {k: previous_wave_matches.get(v, v)for k, v in wave_matches.items()}
            recursive_D.update({(wave_year, k): (previous_wave, v) for k, v in wave_matches.items()})
        wave_matches, check_id_split = update_id(wave_matches,  check_id_split)
        updated_wave[wave_year] = wave_matches
    return recursive_D, updated_wave

def update_id_reserving(d: dict[str, str], id_splits: dict[str, int],
                        reserved: set[str]) -> tuple[dict[str, str], dict[str, int]]:
    '''
    :func:`update_id`, with one more guard: a minted split suffix ``k_N`` also
    avoids every id in ``reserved``.

    ``update_id`` guards a mint only against the ids live in the CURRENT wave
    (GH #504).  An id issued in an EARLIER wave to a lineage that has since
    left the panel is not live, and ``id_splits[k]`` is reset to 0 whenever
    ``k`` has a single claimant, so a later wave can mint it again for a
    different household.  Malawi 2024-25 did so 25 times, 17 of them with
    2019-20 ids (GH #1275 review).
    Pass the ids earlier waves issued as ``reserved``.

    Kept separate from ``update_id`` on purpose: ``update_id``'s source is in
    every panel country's cache fingerprint (their ``panel_ids.py`` imports
    it), and only the waves a country opts into should move.  With an empty
    ``reserved`` the two agree (tests/test_malawi_panel_id_guard.py::
    test_empty_reservations_preserve_legacy_values_and_split_counters).
    '''
    D_inv: dict[str, list[str]] = {}
    for k, v in d.items():
        D_inv.setdefault(v, []).append(k)
    live = set(d.values()) | set(reserved)
    emitted: set[str] = set()
    updated_id: dict[str, str] = {}
    for k, v in D_inv.items():
        if len(v) == 1:
            updated_id[v[0]] = k
            id_splits[k] = 0
            emitted.add(k)
        else:
            for it, v_element in enumerate(v):
                if it == 0:
                    cand = k
                else:
                    split = id_splits.get(k, 0) + it
                    cand = '%s_%d' % (k, split)
                    while cand in live or cand in emitted:
                        split += 1
                        cand = '%s_%d' % (k, split)
                updated_id[v_element] = cand
                emitted.add(cand)
            id_splits[k] = id_splits.get(k, 0) + len(v) - 1
    return updated_id, id_splits


def panel_ids_guarding(frame: pd.DataFrame, *, guard_from: str
                       ) -> tuple[RecursiveDict, dict[str, dict[str, str]]]:
    '''
    :func:`panel_ids` for a ``(t, i) -> previous_i`` frame, except that from
    wave ``guard_from`` on, a minted split suffix also avoids every id an
    earlier wave issued (:func:`update_id_reserving`).

    Waves before ``guard_from`` go through ``update_id`` itself, so their maps
    are byte-identical to :func:`panel_ids`'s.  A country opts in with
    ``Panel IDs: guard_minted_from: <wave>`` in its ``data_scheme.yml``, read
    only by the country's ``panel_ids.py``, which writes the committed
    crosswalk that both build backends serve (GH #1275).
    ``Country._compute_panel_ids`` does not read it: its DataFrame fallback,
    reached only when a country ships no committed JSON, builds with
    :func:`panel_ids` (PR #1604 review -- a guarded branch there moved every
    table's build fingerprint corpus-wide for a route production never takes).
    '''
    updated_wave: dict[str, dict[str, str]] = {}
    check_id_split: dict[str, int] = {}
    issued: set[str] = set()
    sorted_waves = sorted(frame.index.get_level_values('t').unique())
    recursive_D = RecursiveDict()
    for n, wave_year in enumerate(sorted_waves):
        df = frame[frame.index.get_level_values('t') == wave_year].copy().reset_index()
        wave_matches = df[['i', 'previous_i']].dropna().set_index('i')['previous_i'].to_dict()
        previous_wave = sorted_waves[n - 1] if n > 0 else None
        if previous_wave:
            previous_wave_matches = updated_wave[previous_wave]
            wave_matches = {k: previous_wave_matches.get(v, v) for k, v in wave_matches.items()}
            recursive_D.update({(wave_year, k): (previous_wave, v) for k, v in wave_matches.items()})
        if wave_year >= guard_from:
            wave_matches, check_id_split = update_id_reserving(
                wave_matches, check_id_split, issued)
        else:
            wave_matches, check_id_split = update_id(wave_matches, check_id_split)
        updated_wave[wave_year] = wave_matches
        issued |= set(wave_matches.values())
    return recursive_D, updated_wave


class IdWalkError(Exception):
    """``id_walk`` cannot tell whether a wave's household ids are raw or walked.

    Raised for a wave whose ids are *mixed* -- some exist only before a walk,
    others only after it -- or which hold nothing but ids that are both a
    moving key and another key's target (see :func:`_walk_partition`).  Either
    way, renaming would risk walking some rows twice and not renaming would
    risk serving raw ids, so the walk refuses (GH #1245).

    Subclasses ``Exception``, not ``RuntimeError`` / ``ValueError`` /
    ``KeyError``: the derived-table and legacy-fallback paths in ``country.py``
    catch those three and would quietly retry another build.
    """


def _walk_partition(mapping: dict[str, str]) -> tuple[frozenset, frozenset, frozenset]:
    """Split one wave's ``updated_ids`` map into the id classes ``id_walk`` uses.

    With ``K`` the keys that move (``mapping[k] != k``) and ``V`` their targets:

    - ``raw_only = K - V``: an id that moves and is nobody's target.  It can
      appear only BEFORE a walk -- after one, every moved row holds a target and
      every unmoved row holds an id that is not a moving key.  Exact.
    - ``walked_only = V - K``: a target that does not itself move.  It can
      appear only AFTER a walk, provided no current-wave household that keeps
      its id already holds it -- the condition under which the walk is
      collision-free (``panel_ids.py`` guards and ``update_id`` ensure it).
    - ``chained = K & V``: a moving key that is also another key's target.  It
      appears on both sides, which is exactly why a closure-resolved map sent a
      household to the wrong id (GH #1245) and why a second single-pass
      application would move it again.
    """
    moving = {k: v for k, v in mapping.items() if k != v}
    keys, targets = set(moving), set(moving.values())
    return (frozenset(keys - targets), frozenset(targets - keys),
            frozenset(keys & targets))


def id_walk(df: pd.DataFrame, updated_ids: dict[str, dict[str, str]], hh_index: str = 'i',
            state: str = 'unknown', *,
            _parcel_walks: dict[str, tuple[str, bool] | None] | None = None) -> pd.DataFrame:
    '''Re-key household ids into the panel's canonical ids, EXACTLY ONCE.

    Parameters:
        df (DataFrame): Panel data with a MultiIndex, including 't' for wave and 'i' (default) for household ID.
        updated_ids (dict): ``{wave: {current_id: canonical_id, ...}, ...}``.
        hh_index (str): Index name for the household ID level (default is 'i').
        state (str): ``'unknown'`` (default) or ``'raw'``.  Pass ``'raw'`` only
            when the caller knows ``df`` has not been walked -- stage 2 of
            ``load_from_waves`` (a wave's own build) and ``derivation_inputs``
            (raw survey rows).  It changes one thing: a wave whose ids cannot
            say whether it was walked (see below) is renamed instead of
            refused.

    Single-pass rename (GH #1245)
    ------------------------------
    Each wave's map is applied as ONE substitution, ``x -> mapping.get(x, x)``,
    never following chains.  Within a wave the keys are that wave's raw ids and
    the values are canonical (earlier-wave) ids: two namespaces sharing one
    string space.  When a survey renumbers households (Burkina Faso 2021-22),
    household ``X`` maps to ``T`` (its true earlier id) while the household
    whose raw id is ``T`` maps to ``U``.  The old closure resolution
    (``_close_id_map``) sent ``X`` on to ``U`` -- the wrong household -- which
    is why Burkina's ``panel_ids.py`` dropped every such link.

    Exactly once
    ------------
    A single-pass rename is NOT idempotent when a map has such chains: a second
    application moves ``T`` on to ``U``.  And frames are offered to ``id_walk``
    more than once: ``_finalize_result`` re-walks any frame that has lost
    ``attrs['id_converted']``, which a table DERIVED from an already-served one
    always has (measured on d353b7ea7: ``food_quantities`` is walked twice,
    Uganda ``nutrition`` three times).  So each wave decides from its own ids,
    using the classes of :func:`_walk_partition`:

    ==================================  =======================================
    the wave holds                      action
    ==================================  =======================================
    a ``raw_only`` id, no walked_only   rename (unwalked)
    a ``walked_only`` id, no raw_only   leave as is (already walked)
    both                                raise :class:`IdWalkError` (mixed)
    neither, but a ``chained`` id       raise :class:`IdWalkError`
                                        (undecidable); ``state='raw'``: rename
    neither, and no ``chained`` id      rename (a no-op on these ids)
    ==================================  =======================================

    So ``id_walk(id_walk(df)) == id_walk(df)`` for a frame whose first walk
    left at least one ``walked_only`` id in each walked wave, and losing
    ``attrs`` is not a correctness hazard there.  The flag is still set:
    callers use it to skip the work.  A wave with no map, or an empty one, is
    returned untouched.

    Limits, stated (pinned by ``tests/test_id_walk.py``):

    - A *mixed* wave -- walked and unwalked rows of one wave in one frame -- is
      refused only when each side shows its own class.  If one side holds
      nothing but ``chained`` or inert ids it escapes: a walked ``{Q}`` beside a
      raw ``{T}`` is left alone (``T`` stays raw); a walked ``{T}`` beside a
      raw ``{P}`` is renamed (``T`` walked twice).  No code path builds such a
      frame today (measured: 0 mixed waves in 1,250 reads).
    - ``walked_only`` ids in a raw frame mean a target held by a household that
      keeps its id -- a crosswalk collision, which a rename would turn into a
      merge.  Such a wave alone is left as is; beside ``raw_only`` ids it is
      refused as mixed.  Base renamed both (0 occurrences in the corpus).
    - Rows whose ``t`` is NaN are dropped (``unique()`` keeps NaN, the ``==``
      mask matches none of it); unchanged from the closure version.
    '''
    if state not in ('unknown', 'raw'):
        raise ValueError(f"id_walk: state must be 'unknown' or 'raw', not {state!r}")
    if _parcel_walks is not None:
        for wave in _parcel_walks:
            _parcel_walks[wave] = None
    # Guard: a frame with no ROWS (e.g. a wave whose source yielded nothing)
    # or one lacking a 't' level has no waves to split on; the final
    # ``pd.concat([])`` would otherwise raise "No objects to concatenate".
    # ``len``, not ``df.empty``: an index-only frame (no columns) is "empty" to
    # pandas but has rows to walk -- the panel diagnostics' spine is one, and
    # ``df.empty`` returned it unwalked (GH #1245 review).
    if len(df.index) == 0 or 't' not in (df.index.names or []):
        df.attrs['id_converted'] = True
        return df

    dfs = {}
    for wave in df.index.get_level_values('t').unique():
        df_wave = df[df.index.get_level_values('t') == wave].copy()
        mapping = updated_ids.get(wave)
        # Only the opted-in parcel adapter may request the actual applied
        # recipe. Do not treat an absent map or an already walked wave as
        # a successful raw-to-canonical observation.
        witnessed = (_parcel_walks is not None and wave in _parcel_walks
                     and hh_index == 'i' and type(updated_ids) is dict
                     and type(mapping) is dict)
        if witnessed:
            mapping = mapping.copy()
            before = tuple(df_wave.index.get_level_values(hh_index))
            witnessed = (bool(before) and all(isinstance(i, str) for i in before)
                         and all(isinstance(a, str) and isinstance(b, str)
                                 for a, b in mapping.items()))
        n_walked = 0
        if mapping:
            raw_only, walked_only, chained = _walk_partition(mapping)
            ids = set(df_wave.index.get_level_values(hh_index).unique())
            n_raw, n_walked = len(ids & raw_only), len(ids & walked_only)
            if n_raw and n_walked:
                raise IdWalkError(
                    f"id_walk: wave {wave!r} holds {n_raw} id(s) that exist only "
                    f"before a walk and {n_walked} that exist only after one -- "
                    f"unwalked and walked rows mixed in one frame, or a crosswalk "
                    f"target held by a household that keeps its id; e.g. "
                    f"{sorted(ids & raw_only)[:3]} / {sorted(ids & walked_only)[:3]}")
            if not n_raw and not n_walked and ids & chained and state != 'raw':
                raise IdWalkError(
                    f"id_walk: wave {wave!r} holds only ids that are both a moving "
                    f"key and another key's target "
                    f"(e.g. {sorted(ids & chained)[:3]}), so whether it is already "
                    f"walked cannot be told from its ids (GH #1245); a caller that "
                    f"knows the frame is unwalked passes state='raw'")
            if not n_walked:
                df_wave = df_wave.rename(index=mapping, level=hh_index)
        if witnessed and not n_walked and tuple(df_wave.index.get_level_values(hh_index)) == tuple(
                mapping.get(i, i) for i in before):
            moves = sorted((a, b) for a, b in mapping.items() if a != b)
            digest = hashlib.sha256(json.dumps(
                ["one-pass-household-map-v1", moves], separators=(',', ':')).encode()).hexdigest()
            # n_walked == 0 excludes fixed moved targets (V - K) from the
            # witnessed raw domain. An unmoved row thus cannot collide with a
            # moved row. Distinct moved targets rule out the remaining overlap
            # even across TWO independently admitted operand frames.
            _parcel_walks[wave] = (digest, len({b for _, b in moves}) == len(moves))
        dfs[wave] = df_wave
    df = pd.concat(dfs.values(), axis=0)
    df.attrs['id_converted'] = True
    return df


def conversion_table_matching_global(df: pd.DataFrame, conversions: pd.DataFrame, conversion_label_name: str, num_matches: int = 3, cutoff: float = 0.6) -> tuple[pd.DataFrame, dict[str, str]]:
    """
    Returns a Dataframe containing matches and Dictionary mapping top choice
    from a conversion table's labels to item labels from a given df.

    """
    D = defaultdict(dict)
    all_matches = pd.DataFrame(columns=["Conversion Table Label"] +
                               ["Match " + str(n) for n in range(1, num_matches + 1)])
    # difflib.get_close_matches calls len() on every candidate, so any NaN
    # or non-string entry crashes with "TypeError: object of type 'float' has
    # no len()". Coerce both sides to string and drop NA before matching.
    items_unique = df['i'].dropna().astype(str).str.capitalize().unique()
    for l in conversions[conversion_label_name].dropna().astype(str).unique():
        k = difflib.get_close_matches(l.capitalize(), items_unique, n = num_matches, cutoff=cutoff)
        if len(k):
            D[l] = k[0]
            k = [l] + k
            all_matches.loc[len(all_matches.index)] = k + [np.nan] * (num_matches + 1 - len(k))
        else:
            D[l] = l
            all_matches.loc[len(all_matches.index)] = [l] + [np.nan] * num_matches
    return all_matches, D

def category_union(dict_list: list[dict[Any, Any]]) -> tuple[dict[int, Any], ...]:
    """Construct union of a list of dictionaries, preserving unique *values*.

    Returns this union, as well as a list of dictionaries mapping the original
    dicts into the union.

    >>> c1={1:'a',2:'b',3:'c'}
    >>> c2={1:'b',2:'c',3:'d',4:"a'"}
    >>> c0,t1,t2 = category_union([c1,c2])
    >>> c0[t1[2]]==c1[2]
    True
    """
    cv = []
    for i in range(len(dict_list)):
        cv += list(set(dict_list[i].values()))

    cv = list(set(cv))

    c0 = dict(zip(range(len(cv)),cv))

    c0inv = {v:k for k,v in c0.items()}

    t = []
    for i in range(len(dict_list)):
        t.append({k:c0inv[v] for k,v in dict_list[i].items()})

    return c0,*tuple(t)

def category_remap(c: dict[Any, Any], remaps: dict[Any, Any]) -> dict[Any, Any]:
    """
    Return a "remapped" dictionary.

    This is a composition of two dictionaries.
    A dictionary remaps values in dict c into other values in c.
    """
    cinv = {v:k for k,v in c.items()}
    for k,v in remaps.items():
        c[cinv[k]] = v

    return c

def panel_attrition(
    df: pd.DataFrame, waves: Iterable[Any] | None = None, index: str = 'i',
    return_ids: bool = False, split_households_new_sample: bool = True,
) -> pd.DataFrame | tuple[pd.DataFrame, dict[tuple[Any, Any], set[Any]]]:
    """Count distinct IDs and their pairwise overlap within one country.

    Read ``t`` and ``index`` from columns or named index levels. Ignore missing
    IDs and rows without a round. Keep rounds in the order given (first
    occurrence wins), or in observed order when ``waves`` is omitted.
    A single round label given as a string selects just that round.

    The diagonal counts each round's IDs. Each cell above it counts IDs
    in the column round also found in the row round. An absent round
    contributes no IDs. Below the diagonal counts are missing. With
    ``return_ids=True`` also return those sets keyed by (row, column).

    By default a split household with a new ID counts as new. Setting
    ``split_households_new_sample=False`` also counts a column ID such as
    ``A_1_2`` if ``A_1`` or ``A`` was present in the row round. Use this
    only for IDs that encode split lineage with underscore suffixes.
    """
    from ._pooled import refuse_pooled
    for name in ('country', 't', index):
        if name in df.index.names and name in df.columns:
            raise ValueError(f"{name!r} is both a column and an index level")
        if df.index.names.count(name) > 1 or df.columns.tolist().count(name) > 1:
            raise ValueError(f"Ambiguous {name!r} key. Supply exactly one copy.")
    refuse_pooled(df, 'panel_attrition', 'ids and round labels are local to one')

    def key(name):
        if name not in df.index.names:
            return df[name].array
        if isinstance(df.index, pd.MultiIndex):
            pos = df.index.names.index(name)
            level, codes = df.index.levels[pos], df.index.codes[pos]
            # As in food_audit._axis, avoid promoting large integer IDs to
            # floats when a missing entry shares the same index level.
            if pd.api.types.is_integer_dtype(level.dtype) and (codes < 0).any():
                return np.append(level.to_numpy(dtype=object), None)[codes]
        return df.index.get_level_values(name)

    # Extract just the two keys, including on wide or already reset tables.
    keys = pd.DataFrame({'wave': key('t'), 'id': key(index)})
    if waves is None:
        waves = keys['wave'].dropna()
    elif isinstance(waves, str):
        waves = [waves]
    rounds = list(dict.fromkeys(waves))
    ids = {
        wave: set(group['id'])
        for wave, group in keys.dropna().groupby('wave', observed=True, sort=False)
    }
    if not split_households_new_sample:
        parents = {}
        for wave in rounds:
            for identifier in ids.get(wave, ()):
                label = str(identifier)
                if '_' in label:
                    parents[identifier] = {
                        label[:pos] for pos, char in enumerate(label) if char == '_'
                    }

    counts = pd.DataFrame(index=rounds, columns=rounds, dtype='Int64')
    matches = {}
    for pos, start in enumerate(rounds):
        earlier = ids.get(start, set())
        for end in rounds[pos:]:
            later = ids.get(end, set())
            common = earlier & later
            if not split_households_new_sample:
                common.update(identifier for identifier in later - earlier
                              if not earlier.isdisjoint(parents.get(identifier, ())))
            counts.at[start, end] = len(common)
            if return_ids:
                matches[start, end] = common

    return (counts, matches) if return_ids else counts

def write_df_to_org(df: pd.DataFrame, table_name: str, filepath: str | Path | None = None) -> str | None:
    '''
    Writes a DataFrame to an Org-mode table format.
    Parameters:
    df (pandas.DataFrame): The DataFrame to be converted and written.
    table_name (str): The name to be assigned to the Org table.
    filepath (str, optional): The file path where the Org table will be written. 
                              If None, the function returns the Org table as a string, used in Emacs Python Block.
    Returns:
    str: The Org table as a string if filepath is None.
    '''

    from cfe.df_utils import df_to_orgtbl  # lazy: heavy import deferred to first use
    if filepath is not None:
        mode = 'a' if Path(filepath).exists() else 'w'
        with open(filepath, mode, encoding="utf-8") as file:
            file.write(f"#+NAME: {table_name}\n")
            file.write(df_to_orgtbl(df))  # Convert label DataFrame to Org table
            file.write("\n\n")  # Add spacing
    else:
        s = f"#+NAME: {table_name}\n"
        s += df_to_orgtbl(df)
        s += "\n\n"
        return s
    
def map_index(df: pd.DataFrame) -> pd.DataFrame:
    """
    Map index from old parquet file to new index used in data_info.yml
    -- March 11, 2025
    """
    index_names = list(df.index.names) if isinstance(df.index, pd.MultiIndex) else [df.index.name]

    mapping_rules = {}
    if 'w' in index_names:
        mapping_rules['w'] = 't'

    if 'u' in df.index.names:
        # A missing unit is the canonical sentinel, never a minted spelling
        # (GH #1041 ruling; GH #1234).  This used to mint the literal 'unit',
        # which reads as a real unit and collides with genuine ones (Panama's
        # 'unidad').  Function-level import: transformations imports
        # local_tools.  Same keys as before: pd.NA (a StringDtype NA-policy
        # level) and the stringified 'nan' / '<NA>'.  A NaN-policy NaN is
        # still not matched by this rename (GH #1118 residual).
        from .transformations import U_UNKNOWN
        df = df.rename(index={k: U_UNKNOWN for k in ['<NA>', 'nan', pd.NA]}, level='u')

    if mapping_rules:
        df = df.rename_axis(index=mapping_rules)
        index_names = list(df.index.names) if isinstance(df.index, pd.MultiIndex) else [df.index.name]

    needs_swap = False
    if 'j' in index_names:
        if 'i' not in index_names:
            # Old household parquets stored the household under j. A
            # cluster (v) or an individual market price (price_obs) can
            # instead have an item j without any household (#2297).
            needs_swap = 'v' not in index_names and 'price_obs' not in index_names
        else:
            try:
                needs_swap = index_names.index('j') < index_names.index('i')
            except ValueError:
                needs_swap = True

    if needs_swap:
        swap_rules = {
            'i': 'temp_j',
            'j': 'i',
            'previous_j': 'previous_i'
        }
        df = df.rename_axis(index=swap_rules)
        df = df.rename_axis(index={'temp_j': 'j'})

    return df


def melt_visit_intervals(df: pd.DataFrame,
                         start_base: str = 'int_start', end_base: str = 'int_end',
                         out_start: str = 'Interview start', out_end: str = 'Interview end',
                         visit_level: str = 'visit') -> pd.DataFrame:
    """Melt per-visit interview ``(start[, end])`` timestamps onto a ``visit`` index.

    Shared ``df_edit``-hook helper for the ``interview_date`` table (an
    application of the grain-aggregation-policy, SkunkWorks/
    grain_aggregation_policy.org).  The number of enumerator visits needed to
    complete a household questionnaire is distinct from the survey *round*
    (post-planting / post-harvest, already carried by ``t``); some surveys
    record a start (and end) timestamp per such visit.  We preserve every
    visit on an ordinal ``visit`` level rather than keeping only the first.

    Input columns (target names produced by the wave ``myvars``; both lower-
    and capitalised first-letter spellings accepted):

    - visit 1 start = ``start_base`` (default ``int_start``); end = ``end_base``
      (default ``int_end``);
    - visit n>=2 start = ``{start_base}_v{n}``; end = ``{end_base}_v{n}``.

    The END columns are OPTIONAL: a survey that records only a start timestamp
    (e.g. a single interview *date*) supplies just the start columns, and the
    output then carries only ``out_start`` -- the all-NaT ``out_end`` column is
    dropped.  Set ``out_start='Int_t'`` (with no end columns present) to
    reproduce the legacy single-datetime-per-visit shape.

    Output: indexed ``(<original idx>, visit)`` with columns ``out_start`` and
    (where any end is recorded) ``out_end``; ``visit`` is an ordinal ``Int64``
    (1, 2, 3, ...).  A visit whose start AND end are both NaT is DROPPED --
    never fabricated -- so a household not visited that many times does not
    surface at that visit number.  Collapsing ``visit`` with the declared
    ``first`` aggregation reproduces the legacy first-visit-only table.
    """
    def _pick(*names):
        return next((n for n in names if n in df.columns), None)

    def _col(base, n):
        cap = base[:1].upper() + base[1:]
        if n == 1:
            return _pick(base, cap)
        return _pick(f'{base}_v{n}', f'{cap}_v{n}')

    # Discover visits 1..N: stop at the first ordinal with neither a start nor
    # an end column declared.
    specs = []
    n = 1
    while True:
        s, e = _col(start_base, n), _col(end_base, n)
        if s is None and e is None:
            break
        specs.append((n, s, e))
        n += 1
    if not specs:
        return df  # nothing to melt; hand back unchanged (defensive)

    idx_names = list(df.index.names)
    flat = df.reset_index()
    pieces = []
    for vnum, s, e in specs:
        part = flat[idx_names].copy()
        part[visit_level] = vnum
        part[out_start] = pd.to_datetime(flat[s], errors='coerce') if s else pd.NaT
        part[out_end] = pd.to_datetime(flat[e], errors='coerce') if e else pd.NaT
        pieces.append(part)

    out = pd.concat(pieces, ignore_index=True)
    # Drop un-made visits (both start and end NaT); never fabricate a visit.
    out = out[out[out_start].notna() | out[out_end].notna()]
    out[visit_level] = out[visit_level].astype('Int64')
    # Start-only surveys: drop the all-NaT end column entirely.
    if out_end in out.columns and out[out_end].isna().all():
        out = out.drop(columns=[out_end])
    return out.set_index(idx_names + [visit_level])


import importlib.machinery
import importlib.util


@lru_cache(maxsize=64)
def _declared_source_code(origin: str, source: bytes):
    return compile(source, origin, "exec", dont_inherit=True)


def _exec_declared_source_module(spec, module):
    """Execute the declared .py bytes while keeping the existing spec metadata."""
    loader = spec.loader
    if type(loader) is importlib.machinery.SourceFileLoader:
        # Timestamp bytecode can match after a same-size source edit restores
        # its mtime, even though the build key contains the new content hash.
        # Reuse compiled code by actual bytes, never an executed namespace.
        code = _declared_source_code(spec.origin, loader.get_data(spec.origin))
        exec(code, vars(module))
    else:
        loader.exec_module(module)


def get_formatting_functions(mod_path: Path, name: str, general_formatting_functions: dict[str, Any] = {}) -> dict[str, Any]:
    formatting_function = general_formatting_functions.copy()
    if mod_path.exists():
    # Load module dynamically
        spec = importlib.util.spec_from_file_location(name, mod_path)
        formatting_module = importlib.util.module_from_spec(spec)
        if spec.loader is not None:
            _exec_declared_source_module(spec, formatting_module)
        formatting_function.update({
            name: func
            for name, func in vars(formatting_module).items()
            if callable(func)
            })
        return formatting_function
    else:
        formatting_function.update({})
        return formatting_function

def age_handler(age = None, interview_date = None, interview_year = None, format_interv = None, dob = None, format_dob  = None, m = None, d = None, y = None):
    '''
    a function to calculate the age of an individual with the best available information, prioritizes more precise estimates, in cases where day is unknown, the middle of the month is used

    Args:
        interview_date : interview date, can be passed as a list in [y, m, d] format, supports dropping columns from right
        interview_year: year of interview; please enter an estimation in case an interview date is not found
        format_interv: argument to be passed into pd.to_datetime(, format=) for interview_date
        age : age in years
        dob: date of birth, if given in a single column
        format_dob: to be passed into pd.to_datetime(, format=) for date of birth
        m, d, y: month, day, and year of birth respectively, if specified in separate columns

    Returns:
    a float representing the best estimate of the age of an individual
    '''

    final_date_of_birth = None
    final_interview_date = None
    interview_yr = int(interview_year)
    year_born = y

    def is_valid(x):
        """Validate a numeric date component (year, month, day).

        Lower-bounds at 0 so missing-value sentinels common in
        LSMS/EHCVM raw data — ``-1``, ``-99``, ``-97``, ``-98`` —
        are rejected.  Upper-bounds at 2100 to also catch the
        ``9999`` "missing year" sentinel.  Lists must have every
        element pass.
        """
        if isinstance(x, list):
            return all(pd.notna(x)) and all([is_valid(i) for i in x])
        elif pd.notna(x):
            try:
                v = int(float(x))
            except (TypeError, ValueError):
                return False
            return 0 <= v < 2100
        return False

    def _is_plausible_age(x):
        """Validate a reported-age input as a biologically plausible value.

        Distinct from ``is_valid``: ages live in [0, 120], not the
        [0, 2100) range used for year/month/day components.  This
        guard means callers no longer need per-wave ``_clean_age``
        lambdas to filter ``-1`` / ``999`` / ``130`` / ``150``
        sentinels out of reported-age columns.
        """
        if not pd.notna(x):
            return False
        try:
            v = int(float(x))
        except (TypeError, ValueError):
            return False
        return 0 <= v <= 120

    # --- Parse interview date (needed for DOB-based age) ---
    # Note on the ``isinstance(... list)`` short-circuit: ``pd.notna`` on
    # a list returns an ndarray of bools whose truth value is ambiguous,
    # so we must check ``isinstance(... list)`` *before* ``pd.notna``.
    # Without the short-circuit, callers passing ``interview_date=[y,
    # m, d]`` get ``ValueError: The truth value of an array with more
    # than one element is ambiguous`` instead of the documented
    # list-form behaviour.
    if interview_date is not None and (
        isinstance(interview_date, list) or pd.notna(interview_date)
    ):
        if isinstance(interview_date, list):
            if len(interview_date) == 3 and is_valid(interview_date):
                interview_date = str(int(interview_date[1])) + '/' + str(int(interview_date[2])) + '/' + str(int(interview_date[0]))
                format_interv = "%m/%d/%Y"
            elif len(interview_date) >= 2 and is_valid(interview_date):
                interview_date = str(int(interview_date[1])) + '/15/' + str(int(interview_date[0]))
                format_interv = "%m/%d/%Y"
            elif len(interview_date) >= 1 and is_valid(interview_date):
                interview_yr = int(interview_date[0])
        if format_interv:
            final_interview_date = pd.to_datetime(interview_date, format = format_interv)
            interview_yr = final_interview_date.year
        else:
            try:
                final_interview_date = pd.to_datetime(interview_date)
            except (ValueError, TypeError, pd.errors.ParserError):
                final_interview_date = None

    # --- Parse DOB ---
    def _safe_dob(m_, d_, y_):
        """Build a Timestamp from (y, m, d) with graceful downgrade.

        ``is_valid`` only checks each component individually; it does not
        verify that the combination forms a real calendar date.  Without
        this guard, rows with impossible combos (Feb 30, Apr 31, Feb 29
        in a non-leap year, m=0 or m=13 sentinels) crash
        ``pd.to_datetime`` with ``ValueError: day is out of range``.

        Tries the full ``(y, m, d)`` first; if that's not a real date but
        ``(y, m, 15)`` is, returns the month-middle (same precision as
        the year+month-only path).  Returns ``None`` only when the month
        itself is unsalvageable.
        """
        try:
            return pd.Timestamp(date(int(y_), int(m_), int(d_)))
        except (ValueError, TypeError):
            try:
                return pd.Timestamp(date(int(y_), int(m_), 15))
            except (ValueError, TypeError):
                return None

    if dob is not None and pd.notna(dob):
        final_date_of_birth = pd.to_datetime(dob, format = format_dob)
        year_born = final_date_of_birth.year
    elif is_valid([m, d, y]):
        final_date_of_birth = _safe_dob(m, d, y)
    elif is_valid([m, y]):
        try:
            final_date_of_birth = pd.Timestamp(date(int(y), int(m), 15))
        except (ValueError, TypeError):
            # Unsalvageable month (e.g. m=0 or m=13 sentinel); fall
            # through to the year-math path via ``year_born``.
            final_date_of_birth = None

    # --- Compute DOB-derived age if both dates are available ---
    dob_age = None
    if final_interview_date and final_date_of_birth:
        candidate = round((final_interview_date - final_date_of_birth).days / 365.25, 2)
        if 0 <= candidate <= 120:
            dob_age = candidate

    # --- Choose best age estimate ---
    has_reported_age = age is not None and _is_plausible_age(age)

    if has_reported_age and dob_age is not None:
        # Both available: prefer DOB precision when they agree
        # (int(age) truncates, so a 1-year tolerance covers rounding)
        int_age = int(age)
        if abs(int_age - dob_age) <= 1:
            return dob_age
        else:
            return int_age  # disagreement — trust the reported age
    elif dob_age is not None:
        return dob_age
    elif has_reported_age:
        return int(age)
    elif is_valid([year_born, interview_yr]):
        # Year-math fallback: interview_year - year_born.  Clamp to
        # the biological range so swapped-year data errors and
        # implausible chains return NaN rather than a misleading
        # negative or super-centenarian age.
        candidate = int(interview_yr) - int(year_born)
        if 0 <= candidate <= 120:
            return candidate
        return np.nan
    else:
        return np.nan

def infant_age(age, birth_year, visit):
    """``age``, or 0 where it is unknown and the person was born in the year of the visit.

    A second step after :func:`age_handler`, for a baby it leaves without an age: a
    wave's fieldwork can run into a second year, and with no month of birth, or a
    stand-in date of birth that falls after the visit, age_handler subtracts the birth
    year from the wave's ONE nominal year and gets -1.  Such a baby is under one,
    whatever the month (ruling 31(a), @ligon 2026-12-22).  A known age is returned
    unchanged, so nobody else's age can move.  Kept apart from age_handler so that only
    the waves which call it rebuild.

    ``visit`` is the household's own visit date, or just its year as a number; never
    the wave's nominal year.
    """
    if pd.notna(age):
        return age
    born = pd.to_numeric(birth_year, errors='coerce')
    if isinstance(visit, (int, float, np.number)):
        year = visit
    else:
        date_of_visit = pd.to_datetime(visit, errors='coerce')
        year = np.nan if pd.isna(date_of_visit) else date_of_visit.year
    # A missing year equals nothing, itself included.
    return 0 if pd.notna(born) and born == year else age

def age_handler_wrapper(df, interview_date = None, interview_year = None, format_interv = None, age = None, dob = None, format_dob = None, m = None, d = None, y = None):
    '''
    a function that calculates ages for rows in a dataframe by calling age_handler 

    Args:
        df: the dataframe
        interview_date : column interview date
        interview_year: int year of interview or column, should exist for all rows
        format_interv: argument to be passed into pd.to_datetime(, format=) for interview_date
        age : column age
        dob: column date of birth
        format_dob: to be passed into pd.to_datetime(, format=) for date of birth
        m, d, y: columns month, day, and year of birth respectively

    Returns:
    returns a new Series with the calculated ages
    '''
    
    def row_funct(row):
        r_age = row[age] if age else None
        r_interview_date = row[interview_date] if interview_date else None
        if isinstance(interview_year, str):
            iy = row[interview_year]
        else:
            iy = interview_year
        r_dob = row[dob] if dob else None
        r_m = row[m] if m else None
        r_d = row[d] if d else None
        r_y = row[y] if y else None
        return age_handler(age = r_age, interview_date = r_interview_date, interview_year = iy, format_interv = format_interv, dob = r_dob, format_dob  = format_dob, m = r_m, d = r_d, y = r_y)

    return df.apply(row_funct, axis=1)


def age_in_months(years, months):
    """Age in months from a stated age in completed years and further months.

    ``years`` and ``months`` are Series on one index.  Where both are given, the
    age is years x 12 + months (GH #2355).  Where one is blank, the other stands
    alone: years x 12, or a months answer that holds the whole age.

    Twelve months beside a year or more is added like any other answer: a choice,
    since the survey manuals round to the nearest month.  More than twelve beside a
    year or more cannot be the months beyond completed years, and is not added.
    Beside 0 years it is taken as the whole age: 0 years and 14 months is 14.
    """
    years, months = (pd.to_numeric(x, errors='coerce').astype('float64')
                     for x in (years, months))
    beyond = months.mask((years >= 1) & (months > 12))
    return (years * 12).add(beyond, fill_value=0)




def all_dfs_from_orgfile(orgfn: str | Path, set_columns: bool = True, to_numeric: bool = True, encoding: str | None = None) -> dict[str, pd.DataFrame]:
    """
    Read all named org-mode tables from a .org file and return as a dictionary of DataFrames.
    
    Parameters:
        orgfn (str): Path to the org file.
        set_columns (bool): Whether to use the first table row as column names.
        to_numeric (bool): Attempt to convert all values to numeric.
    
    Returns:
        dict: {table_name: DataFrame}

    A ``#+key: <column>`` line in the run of ``#+`` lines directly ABOVE a
    table's ``#+name:`` declares that table's key column (GH #928); it is
    recorded as ``df.attrs[CATEGORICAL_KEY_ATTR]`` and validated here, so a
    mistake raises :class:`CategoricalKeyDeclarationError` naming the file
    and table.  Every other ``#+`` line is skipped, as before.

    **Above, never below** ``#+name:``.  Org attaches ``#+name:`` to the
    element that FOLLOWS it, and ``#+key:`` is not an Org affiliated keyword,
    so a ``#+key:`` line between ``#+name:`` and the table becomes that
    element: measured with Emacs 29.1 (``org-element``), the table is left
    unnamed and ``org-babel-ref-resolve`` reports "Reference not found".
    Above ``#+name:`` the table keeps its name.  The below-placement is
    therefore refused rather than ignored.

    Declaring the same ``#+name:`` more than once in *orgfn* (exact or
    case-folded) raises :class:`CategoricalMappingConflictError` (GH #1082)
    rather than silently overwriting the earlier table with the later one.
    """
    with open(orgfn, 'r', encoding=encoding) as f:
        return _all_dfs_from_org_lines(f.readlines(), orgfn, set_columns, to_numeric)


def _all_dfs_from_org_lines(contents, orgfn, set_columns, to_numeric):
    """Parse already-decoded Org input while retaining its original locator."""
    tables = {}
    # Case-folded #+name: -> (first declared name, 1-based line) (GH #1082).
    seen: dict[str, tuple[str, int]] = {}
    # (column, 1-based line) of a #+key: still waiting for its #+name:
    pending = None
    i = 0
    while i < len(contents):
        line = contents[i].strip()

        table_name = _org_name_from_line(line)
        if table_name is not None:
            name_line = i + 1
            name_key = table_name.lower()
            if name_key in seen:
                first_name, first_line = seen[name_key]
                detail = (
                    f"{first_name!r} at line {first_line}, "
                    f"{table_name!r} at line {name_line}"
                    if first_name != table_name
                    else f"lines {first_line}, {name_line}"
                )
                raise CategoricalMappingConflictError(
                    f"Table {table_name!r} is declared more than once in "
                    f"{orgfn} ({detail}).  A file must declare a table name "
                    f"once (GH #1082)."
                )
            seen[name_key] = (table_name, name_line)
            key = pending[0] if pending is not None else None
            pending = None
            i += 1
            # Skip any extra #+ lines (but stop if another #+name: begins!)
            while (
                i < len(contents)
                and contents[i].strip().startswith('#+')
                and _org_name_from_line(contents[i]) is None
            ):
                if contents[i].strip().lower().startswith(_ORG_KEY_KEYWORD):
                    raise CategoricalKeyDeclarationError(
                        f"{orgfn}:{i + 1}: the #+key: for table "
                        f"{table_name!r} sits BELOW its #+name: line.  Put it "
                        f"on the line above #+name: -- Org attaches #+name: "
                        f"to the next element, so a #+key: line between them "
                        f"unnames the table (Babel :var cannot find it).")
                i += 1
            
            # Start reading table
            table_lines = []
            header = None

            if i < len(contents) and contents[i].strip().startswith('|'):
                if set_columns:
                    header = [s.strip() for s in contents[i].strip().split('|')[1:-1]]
                    i += 1

            while i < len(contents) and contents[i].strip().startswith('|'):
                row = contents[i].strip()
                if row.startswith('|-'):  # separator line
                    i += 1
                    continue
                row_data = [s.strip() for s in row.split('|')[1:-1]]
                table_lines.append(row_data)
                i += 1

            df = pd.DataFrame(table_lines, columns=header if set_columns else None)
            df = df.replace({'---': np.nan})

            if to_numeric:
                df = df.apply(_to_numeric)

            if key is not None and set_columns:
                if not key or not header or key not in header:
                    raise CategoricalKeyDeclarationError(
                        f"Table {table_name!r} in {orgfn} declares "
                        f"#+key: {key!r}, which is not one of its columns "
                        f"{header}.")
                if key in CATEGORICAL_RESERVED_COLUMNS:
                    raise CategoricalKeyDeclarationError(
                        f"Table {table_name!r} in {orgfn} declares "
                        f"#+key: {key!r}, a reserved column "
                        f"({sorted(CATEGORICAL_RESERVED_COLUMNS)}) that is "
                        f"never a key.")
                # Last, so no frame operation above can drop it.
                df.attrs[CATEGORICAL_KEY_ATTR] = key

            tables[table_name] = df
        elif line.lower().startswith(_ORG_KEY_KEYWORD):
            value = line.split(':', 1)[1].strip()
            if pending is not None:
                raise CategoricalKeyDeclarationError(
                    f"{orgfn}:{i + 1}: two #+key: lines above one #+name: "
                    f"({pending[0]!r} at line {pending[1]}, then {value!r}).")
            pending = (value, i + 1)
            i += 1
        else:
            if pending is not None and not line.startswith('#+'):
                raise CategoricalKeyDeclarationError(
                    f"{orgfn}:{pending[1]}: #+key: {pending[0]!r} is not "
                    f"attached to a table; it must sit in the run of #+ lines "
                    f"directly above a #+name: line, with nothing else "
                    f"between.")
            i += 1

    if pending is not None:
        raise CategoricalKeyDeclarationError(
            f"{orgfn}:{pending[1]}: #+key: {pending[0]!r} is not attached to "
            f"a table (no #+name: follows it).")
    return tables
