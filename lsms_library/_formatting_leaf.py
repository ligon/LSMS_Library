"""Source-bound loading for explicitly declared, trusted formatting leaves."""

from functools import lru_cache
from pathlib import Path
from typing import Callable


@lru_cache(maxsize=16)
def _namespace(path: Path, source: bytes) -> dict:
    # Only callers with an explicit known leaf use this loader. It is not a
    # module importer: never consult or change sys.path, sys.modules or pyc.
    filename = str(path)
    namespace = {"__file__": filename, "__name__": f"_lsms_formatting_leaf_{path.stem}"}
    exec(compile(source, filename, "exec", dont_inherit=True), namespace)
    return namespace


def load_callable(path: str | Path, name: str) -> Callable:
    """Resolve a callable from the same captured bytes that identify its generation."""
    path = Path(path).resolve()
    source = path.read_bytes()
    namespace = _namespace(path, source)
    try:
        value = namespace[name]
    except KeyError as exc:
        raise AttributeError(f"{path}: no formatting leaf {name!r}") from exc
    if not callable(value):
        raise TypeError(f"{path}: formatting leaf {name!r} is not callable")
    return value


def load_bindings(path: str | Path, *, strings: tuple[str, ...] = (),
                  callables: tuple[str, ...] = ()) -> tuple:
    """Read one source generation and return the named strings, then callables."""
    path = Path(path).absolute()
    try:
        source = path.read_bytes()
    except OSError as exc:
        # This is a missing formatter, not unavailable survey data.
        raise ImportError(f"{path}: cannot read formatting source") from exc
    namespace = _namespace(path, source)
    values = []
    for name in (*strings, *callables):
        try:
            value = namespace[name]
        except KeyError as exc:
            # AttributeError here would be masked by Wave.__getattr__.
            raise ImportError(f"{path}: no formatting leaf {name!r}") from exc
        if name in strings:
            if not isinstance(value, str):
                raise TypeError(f"{path}: formatting leaf {name!r} is not a string")
        elif not callable(value):
            raise TypeError(f"{path}: formatting leaf {name!r} is not callable")
        values.append(value)
    return tuple(values)
