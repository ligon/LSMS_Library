"""Which other processes are rebuilding a table on this data root (GH #1748).

A rebuild first deletes the table's script-path wave files (GH #479), so that
an incomplete or outdated one is made again.  It could delete a file that
another process had just written and not read yet; that process then served its
table without the wave.  So a rebuild holds a shared ``flock`` on
``var/<table>.build.lock``, the kind ``_country_publication`` uses, until the
outermost table call returns.  A rebuild that finds nobody else there deletes
as it always did.

The operating system holds the lock, not the file: a process that ends in any
way gives it up, and the file may stay or be deleted.  Without a lock (a
read-only root, a file system with none, or another node where locks are
local) a rebuild deletes, as before; nothing raises or waits for one.
"""
from contextlib import contextmanager
import contextvars
import functools
import json
import os
import time

# {lock path: descriptor} of the table call being served, or None outside one.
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


def _share(fd) -> bool:
    deadline = time.monotonic() + _WAIT
    while (got := _lock(fd, alone=False)) is False and time.monotonic() < deadline:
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
    if held := _HELD.get():
        env[_ENV] = json.dumps(sorted({*_ancestors(), *map(str, held)}))


@contextmanager
def rebuild(path):
    """Join the rebuilds of one table; yield whether another process has one.

    The caller deletes inside the block.  If alone, it is locked exclusively
    there, so nobody can start in between.
    """
    held = _HELD.get()
    fd = held.get(path) if held else None  # a second descent of the same call
    if fd is None:
        fd = _open(path)
    kept = False
    try:
        alone = None if fd is None else _lock(fd, alone=True)
        shared = alone is False and _share(fd)
        yield shared and str(path) not in _ancestors()
        if held is not None and (shared or (alone and _share(fd))):
            held[path] = fd
            kept = True
    finally:
        if not kept and fd is not None:
            if held:
                held.pop(path, None)
            os.close(fd)


@contextmanager
def _call():
    """One table call; the outermost gives up its locks at the end."""
    if _HELD.get() is not None:
        yield
        return
    held = {}
    token = _HELD.set(held)
    try:
        yield
    finally:
        _HELD.reset(token)
        for fd in held.values():
            os.close(fd)


@contextmanager
def launch(path):
    """Hold the lock from a wave script's launch until its file is read."""
    with _call():
        held = _HELD.get()
        if path not in held and (fd := _open(path)) is not None:
            if _share(fd):
                held[path] = fd
            else:
                os.close(fd)
        yield


def table_call(fn):
    """Wrap a generated table method in :func:`_call`."""
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        with _call():
            return fn(*args, **kwargs)
    return wrapper
