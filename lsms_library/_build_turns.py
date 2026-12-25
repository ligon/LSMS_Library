"""Which processes are rebuilding a table on this data root right now (GH #1748).

A rebuild first deletes the table's script-path wave files (GH #479), so that
an incomplete or outdated file is made again.  A second process doing so could
delete a file that the first had just written and not read yet, and the first
then served its table without that wave.

Every rebuild therefore holds a shared ``flock`` on ``var/<table>.build.lock``
until its table call returns.  The operating system drops the lock when the
process ends, however it ends.  A rebuild that finds nobody else there deletes
as before.  Nothing here writes a byte of a build's output, and where the file
system has no locks everything is as it was without them.
"""
from contextlib import contextmanager
import contextvars
import functools
import os
import time

# {lock path: descriptor} of the generated table call being served, else None.
_HELD: contextvars.ContextVar = contextvars.ContextVar("lsms_build_turns", default=None)
_WAIT = 10.0  # seconds; an exclusive holder only deletes a few files


def _open(path):
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        flags = getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
        try:
            return os.open(path, os.O_RDWR | os.O_CREAT | flags, 0o666)
        except PermissionError:  # another user's lock file on a shared root
            return os.open(path, os.O_RDONLY | flags)
    except OSError:
        return None


def _share(fd) -> bool:
    import fcntl
    deadline = time.monotonic() + _WAIT
    while True:
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            return True
        except BlockingIOError:
            if time.monotonic() > deadline:
                return False
            time.sleep(0.01)
        except OSError:
            return False


@contextmanager
def rebuild(path):
    """Join the rebuilds of one table; yield whether another one is under way.

    The caller deletes inside the block: alone, it holds the lock exclusively
    there, so nobody can start in between.  Afterwards the lock is shared
    until the enclosing table call returns (:func:`table_call`).
    """
    held = _HELD.get()
    if held is not None and path in held:
        os.close(held.pop(path))  # a second descent of one call: not "another"
    fd = _open(path)
    keep = False
    try:
        others = False
        if fd is not None:
            try:
                import fcntl
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                others = _share(fd)
            except (ImportError, OSError):
                os.close(fd)
                fd = None
        yield others
        if fd is not None and held is not None and (others or _share(fd)):
            held[path] = fd
            keep = True
    finally:
        if fd is not None and not keep:
            os.close(fd)


@contextmanager
def launch(path):
    """Hold the lock from a wave script's launch until its file is read."""
    held = _HELD.get()
    fd = None if held is not None and path in held else _open(path)
    try:
        if fd is not None:
            try:
                _share(fd)
            except ImportError:
                pass
        yield
    finally:
        if fd is not None:
            os.close(fd)


def table_call(fn):
    """Wrap a generated table method: its rebuild's lock ends with the call."""
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        held = {}
        token = _HELD.set(held)
        try:
            return fn(*args, **kwargs)
        finally:
            _HELD.reset(token)
            for fd in held.values():
                os.close(fd)
    return wrapper
