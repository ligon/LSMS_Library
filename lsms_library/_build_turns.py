"""Which other processes are rebuilding a table on this data root (GH #1748).

A rebuild first deletes the table's script-path wave files (GH #479), so that
an incomplete or outdated one is made again.  It could delete a file that
another process had just written and not read yet; that process then served its
table without the wave.  So a rebuild holds a shared ``flock`` on
``var/<table>.build.lock``, the kind ``_country_publication`` uses, until the
outermost table call returns.  A rebuild that finds nobody else there deletes
as it always did. With concurrent readers the path stays in place, even if
it is stale. A writer can replace the file between a stamp check and unlink.
The wave read gate rejects the files this call would have removed.

The operating system holds the lock, not the file: a process that ends in any
way gives it up, and the file may stay or be deleted.  Without a lock (a
read-only root, a file system with none, or another node where locks are
local) a rebuild deletes as before. A known exclusive holder gets a short
grace period. Failure to join it aborts the call before any unlocked launch.
"""
from contextlib import contextmanager
import contextvars
import functools
import json
import os
import threading
import time
from typing import NamedTuple


class _Lease(NamedTuple):
    fd: int
    # Under a shared lock a rebuild rejects files at the read gate.
    # "all" means a repeat descent of our own call, "stale" a peer's build.
    reject: str | None = None


class _Call(dict):
    """Locks belong to this synchronous call, even if its context is copied."""

    def __init__(self):
        super().__init__()
        self.owner = threading.get_ident()


def _current():
    held = _HELD.get()
    if held is not None and held.owner == threading.get_ident():
        return held
    return None


# {lock path: lease} of the table call being served, or None outside one.
# Forked wave workers inherit it: their copies are the same lock.
_HELD: contextvars.ContextVar = contextvars.ContextVar("lsms_build_turns", default=None)
# The paths this process's ancestors hold: they wait for it, and are not others.
_ENV = "_LSMS_BUILD_TURNS"
_WAIT = 2.0  # seconds for another rebuild to finish deleting; not for a build


def _lock(fd, *, alone: bool) -> bool | None:
    """Take the lock now: ``None`` if the file system has none."""
    try:
        import fcntl
        fcntl.flock(fd, (fcntl.LOCK_EX if alone else fcntl.LOCK_SH) | fcntl.LOCK_NB)
        return True
    except BlockingIOError:
        return False
    except (ImportError, OSError):
        return None


def _wait(fd, *, alone=False) -> bool:
    deadline = time.monotonic() + _WAIT
    while (got := _lock(fd, alone=alone)) is False:
        if time.monotonic() >= deadline:
            raise TimeoutError("Timed out waiting for a wave cache eviction or repair. "
                               "Retry the table call.")
        time.sleep(0.01)
    return bool(got)


def _open(path):
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        return os.open(path, os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o666)
    except OSError:
        return None


def _ancestors() -> list:
    try:
        return list(json.loads(os.environ.get(_ENV) or "[]"))
    except (TypeError, ValueError):
        return []


def tell_child(env) -> None:
    """Name the locks held here to a child that builds on our behalf."""
    if held := _current():
        env[_ENV] = json.dumps(sorted({*_ancestors(), *map(str, held)}))


def deferred(path):
    """Which hashless files are logically absent for this rebuild?"""
    held = _current()
    if held and path in held:
        return held[path].reject
    return None


@contextmanager
def rebuild(path):
    """Yield whether a peer is active. Only an exclusive holder can unlink.

    A repeated descent of the same call or a forked worker must not upgrade
    a shared descriptor. flock upgrades can drop the existing lock. Treat
    those wave files as absent locally, just as after an exclusive eviction.
    """
    held = _current()
    if held and path in held:
        held[path] = _Lease(held[path].fd, "all")
        yield False
        return

    fd = _open(path)
    if fd is None:
        yield False
        return
    kept = False
    try:
        alone = _lock(fd, alone=True)
        shared = alone is False and _wait(fd)
        peer = shared and str(path) not in _ancestors()
        if shared and held is not None:
            held[path] = _Lease(fd, "stale" if peer else "all")
        yield peer
        if held is not None and (shared or (alone and _wait(fd))):
            held.setdefault(path, _Lease(fd))
            kept = True
    finally:
        if not kept:
            if held and path in held and held[path].fd == fd:
                held.pop(path)
            os.close(fd)


@contextmanager
def _call():
    """One table call; the outermost gives up its locks at the end."""
    if _current() is not None:
        yield
        return
    held = _Call()
    token = _HELD.set(held)
    try:
        yield
    finally:
        # A scheduled callback may still have a copy of our context. It
        # must get a new lifetime, even if an fd number has since been reused.
        held.owner = None
        _HELD.reset(token)
        while held:
            _, lease = held.popitem()
            os.close(lease.fd)


@contextmanager
def repair_lock(path, folder, *, exclusive):
    """Exclude a GH #1071 unlink while a script produces or reads its file.

    A country rebuild already holds the shared table lock when it discovers
    an unreadable file. Upgrading that descriptor would drop protection for
    other waves, including forked workers. Use a separate lock per physical
    folder. Recovery holds it only while rechecking the identity and unlinking.
    """
    name = str(folder).replace("/", "_").replace("\\", "_")
    fd = _open(path.with_name(f"{path.stem}.{name}.lock"))
    try:
        if fd is not None:
            _wait(fd, alone=exclusive)
        yield
    finally:
        if fd is not None:
            os.close(fd)


@contextmanager
def launch(path):
    """Hold the lock from a wave script's launch until its file is read."""
    with _call():
        held = _current()
        if path in held or (fd := _open(path)) is None:
            yield
            return
        try:
            if _wait(fd):
                held[path] = _Lease(fd)
            yield
        finally:
            # A launch on its own protects just this producer and read. A
            # later descent (e.g. after a GH #1829 probe with no output)
            # must still be able to acquire an exclusive eviction lock.
            if path in held and held[path].fd == fd:
                held.pop(path)
            os.close(fd)


def table_call(fn):
    """Wrap a generated table method in :func:`_call`."""
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        with _call():
            return fn(*args, **kwargs)
    return wrapper
