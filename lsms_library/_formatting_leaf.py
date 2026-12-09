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
