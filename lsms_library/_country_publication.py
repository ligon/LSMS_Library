"""Prepared clean Country publication, separate from building and serving.

This pilot coordinates cooperating writers on the same filesystem. A missing
lock, unknown incumbent proof or incomparable coverage cannot authorize a
live replacement. See the #1831 clean-country-publication ledger.
"""
from contextlib import contextmanager
from dataclasses import dataclass
import json
import os
import re
from pathlib import Path
import stat
import sys

from .local_tools import (
    _BUILD_DROPS_KEY, _CACHE_HASH_KEY, _CACHE_WAVES_KEY, _CountryCacheFooter,
)


@dataclass(frozen=True)
class Generation:
    expected: str | None

    def check(self, current):
        """Never switch a completed build's stamp to a later generation."""
        if self.expected is None:
            return
        observed = current()
        if observed is None:
            raise RuntimeError("Country generation unavailable; refusing to publish its cache")
        if observed != self.expected:
            raise RuntimeError(
                "Country inputs changed during the ordinary build; refusing to publish its cache"
            )


@dataclass(frozen=True)
class _Evidence:
    generation: bytes | None
    coverage: tuple[str, ...] | None
    degraded: bool | None
    identity: tuple[int, int] | None
    readable_hashless: bool = False


_UNKNOWN = _Evidence(None, None, None, None)
_OPEN_GUARDS = getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)


def _strict_list(metadata, key):
    raw = metadata.get(key)
    if raw is None:
        return None
    try:
        value = json.loads(raw)
    except (ValueError, TypeError, RecursionError):
        return None
    return value if isinstance(value, list) else None


def _file_identity(info):
    if (not stat.S_ISREG(info.st_mode) or not info.st_ino
            or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
        return None
    return info.st_dev, info.st_ino


def _path_identity(path):
    return _file_identity(path.lstat())


def _path_unchanged(path, expected):
    try:
        current = _path_identity(path)
    except FileNotFoundError:
        return expected is None
    except OSError:
        return False
    return current is not None and current == expected


def _open_snapshot(path):
    if not _OPEN_GUARDS:
        return path.open("rb")
    return open(path, "rb", opener=lambda name, flags: os.open(name, flags | _OPEN_GUARDS))


def _evidence(path, declared):
    """One regular-file snapshot, not proof that all column pages decode.

    The portable open assumes non-adversarial parent directories. Compare the
    name and descriptor before parsing; don't claim atomic no-follow on a
    platform that lacks it. Close the stream before any subsequent replace.
    """
    try:
        identity = _path_identity(path)
    except FileNotFoundError:
        return None
    except OSError:
        return _UNKNOWN
    if identity is None:
        return _UNKNOWN
    try:
        with _open_snapshot(path) as stream:
            if (_file_identity(os.fstat(stream.fileno())) != identity
                    or not _path_unchanged(path, identity)):
                return _UNKNOWN
            footer = _CountryCacheFooter(stream)
            if not footer.parsed or not _path_unchanged(path, identity):
                return _UNKNOWN
            metadata = footer.metadata
    except OSError:
        return _UNKNOWN
    generation = metadata.get(_CACHE_HASH_KEY)
    if not isinstance(generation, bytes) or not generation:
        generation = None
    else:
        # Match the ordinary read gate: a known, differing stamp is stale,
        # even if it was written under a historical scheme. An undecodable
        # stamp is unknown, not proof that the incumbent can be replaced.
        try:
            generation.decode()
        except UnicodeDecodeError:
            generation = None
    values = _strict_list(metadata, _CACHE_WAVES_KEY)
    coverage = None
    if values is not None and all(isinstance(w, str) and w in declared for w in values):
        # The writer preserves ordered coverage, including repeated requests.
        # Comparisons below use sets; the exact candidate tuple is checked here.
        coverage = tuple(values)
    drops = _strict_list(metadata, _BUILD_DROPS_KEY)
    degraded = (False if _BUILD_DROPS_KEY not in metadata else
                bool(drops) if drops is not None and all(isinstance(d, dict) for d in drops) else None)
    return _Evidence(generation, coverage, degraded, identity,
                     readable_hashless=_CACHE_HASH_KEY not in metadata)


def _guard_identity(info):
    """A persistent guard must be a single-linked regular file."""
    return _file_identity(info) if info.st_nlink == 1 else None


def _same_lock(path, fd, initial):
    try:
        identity = _guard_identity(os.fstat(fd))
        named = _guard_identity(path.lstat())
    except OSError:
        return False
    return (identity is not None and (initial is None or identity == initial)
            and named == identity)


@contextmanager
def _posix_guard(path, initial):
    """No guard-content or mode mutation, even before identity is known."""
    try:
        import fcntl
        flags = os.O_RDWR | os.O_NONBLOCK | getattr(os, "O_NOFOLLOW", 0)
        if initial is None:
            flags |= os.O_CREAT | os.O_EXCL
        fd = os.open(path, flags, 0o600)
    except (ImportError, AttributeError, OSError):
        yield None
        return
    try:
        held = False
        if _same_lock(path, fd, initial):
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                held = _same_lock(path, fd, initial)
            except OSError:
                pass
        yield fd if held else None
    finally:
        os.close(fd)


@contextmanager
def _guard(path):
    """Nonblocking native guard. Never unlink or substitute this inode."""
    try:
        initial = _guard_identity(path.lstat())
    except FileNotFoundError:
        initial = None
    except OSError:
        yield None
        return
    else:
        if initial is None:
            yield None
            return
    with _posix_guard(path, initial) as fd:
        yield fd


def supports_cooperative_publication() -> bool:
    """Only the exercised Linux protocol is enabled by the ordinary writer."""
    return sys.platform == 'linux'


def publish(candidate: Path, target: Path, *, admission: Generation, current_hash,
            completed_waves, declared_waves) -> str:
    """Promote an invocation-owned stamped file, or keep the peer's pathname.

    The caller serializes and owns the candidate outside the guard. Coverage
    means completed logical waves. Return "published", "kept", or "unavailable";
    input-generation drift raises, including on a busy or unsupported guard.
    A stale incumbent is not coverage evidence for this generation. With an
    eligible same-generation incumbent, clean strict growth can replace it,
    and a clean equal-coverage candidate may heal recorded dropped inputs.
    Otherwise preserve the incumbent and let the caller return its own result.
    """
    if admission.expected is None:
        return "unavailable"
    covered = tuple(completed_waves)
    declared = frozenset(declared_waves)
    expected = admission.expected.encode()
    lock = target.with_name(target.name + ".publish.lock")
    with _guard(lock) as fd:
        # These are metadata checks only. No serialization, dataframe decode,
        # or producer is under the guard.
        admission.check(current_hash)
        if fd is None or not _same_lock(lock, fd, None):
            return "unavailable"

        proof = _evidence(candidate, declared)
        if proof is _UNKNOWN:
            return "unavailable"
        if (not re.fullmatch(rb"[0-9a-f]{64}", expected)
                or proof is None or proof.generation != expected or proof.coverage != covered
                or proof.degraded is None):
            raise RuntimeError("Country publication candidate lacks its expected generation or coverage")

        incumbent = _evidence(target, declared)
        if incumbent is not None:
            # #809 treats a genuinely hashless Country footer as stale.
            # Replace it only with the proven private rebuild above, not by
            # stamping old bytes. Unreadable or invalid stamps stay unknown.
            if incumbent.generation is None and not incumbent.readable_hashless:
                return "kept"
            if incumbent.generation == expected:
                if incumbent.coverage is None or incumbent.degraded is None or proof.degraded:
                    return "kept"
                prior, selected = set(incumbent.coverage), set(covered)
                if not (prior < selected or (prior == selected and incumbent.degraded)):
                    return "kept"

        admission.check(current_hash)
        if (not _same_lock(lock, fd, None) or not _path_unchanged(candidate, proof.identity)
                or not _path_unchanged(target, None if incumbent is None else incumbent.identity)):
            return "unavailable"
        try:
            os.replace(candidate, target)
        except OSError:
            return "unavailable"
        return "published"
