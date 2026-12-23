"""How far the households of a sampling cluster agree on where it is (GH #2241).

``cluster_features`` serves one coordinate pair per cluster: that of its most
complete household row (GH #871).  Where the released household pairs of a
cluster disagree, the served table cannot say so, because the other rows are
gone.  :func:`cluster_coordinate_agreement` counts them on the household rows,
before the selection.  It returns counts only and no coordinate.

Ruled by the maintainer, 2026-12-23 (ruling 30): a separate helper, not a
column of ``cluster_features``, which would rebuild that table everywhere.

Keep this module out of the build path.  No country script, ``Wave`` method or
``transformations`` function may import it: ``framework_imports_fingerprint``
folds what a country script imports into that country's cache hashes
(``tests/test_gh2241_cluster_agreement.py`` checks).
"""
from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING

import pandas as pd

if TYPE_CHECKING:
    from .country import Country

__all__ = ["cluster_coordinate_agreement", "count_agreement"]

_PAIR = ["Latitude", "Longitude"]

#: The columns returned, in order.
COLUMNS = ["households", "households_with_pair", "distinct_pairs"]


def count_agreement(frame: pd.DataFrame) -> pd.DataFrame:
    """Counts per ``(t, v)`` from a household-grain ``cluster_features`` frame.

    *frame* is what ``Country(c)[wave].grab_data('cluster_features')`` returns:
    ``t``, ``v`` and ``i`` as index levels or columns, with ``Latitude`` and
    ``Longitude``.  See :func:`cluster_coordinate_agreement` for the columns.
    A frame without one of these raises ``ValueError``: counts made without the
    household or the coordinates would read as agreement.
    """
    levels = [n for n in frame.index.names if n is not None and n not in frame.columns]
    flat = frame.reset_index(levels) if levels else frame
    missing = [c for c in ("t", "v", "i", *_PAIR) if c not in flat.columns]
    if missing:
        raise ValueError(f"the cluster_features rows have no {', '.join(missing)}")
    flat = flat[["t", "v", "i", *_PAIR]].reset_index(drop=True)
    # A household that names no cluster belongs to none; it is counted aside.
    homeless = flat["v"].isna()
    no_cluster = {str(t): int(n)
                  for t, n in flat[homeless].groupby("t", observed=True)["i"].nunique().items()}
    flat = flat[~homeless]
    keys = ["t", "v"]
    paired = flat[flat[_PAIR].notna().all(axis=1)]
    out = pd.DataFrame({
        "households": flat.groupby(keys, observed=True)["i"].nunique(),
        "households_with_pair": paired.groupby(keys, observed=True)["i"].nunique(),
        "distinct_pairs": paired.drop_duplicates(keys + _PAIR)
                                .groupby(keys, observed=True).size(),
    }, columns=COLUMNS)
    out = out.reindex(flat.groupby(keys, observed=True).size().index)
    out = out.fillna(0).astype("int64")
    out.attrs["households_without_cluster"] = no_cluster
    return out


def cluster_coordinate_agreement(country: "Country | str",
                                 waves: Iterable[str] | None = None) -> pd.DataFrame:
    """Household counts behind each cluster's served coordinate pair.

    Parameters
    ----------
    country : Country or str
        E.g. ``'Ethiopia'``.
    waves : iterable of str, optional
        Entries of ``Country.waves``; every wave by default.

    Returns
    -------
    DataFrame
        Index ``(t, v)``, the keys of ``cluster_features``.  Columns:

        - ``households``: households of the cluster in the household rows;
        - ``households_with_pair``: those with both a latitude and a longitude;
        - ``distinct_pairs``: how many different pairs those households hold.

        ``distinct_pairs`` is 0 where no household has a pair, 1 where all that
        have one agree, and 2 or more where they do not.
        ``households_with_pair < households`` says that some have none.
        ``attrs['households_without_cluster']`` counts, per ``t``, households
        whose cluster is not recorded, which are in no row.

    Raises
    ------
    ValueError
        A requested wave's rows name no household, or carry no coordinates.
        The message names every such wave and the ones that can be counted.

    Notes
    -----
    Two pairs are the same only if both numbers are equal as released.  Pairs
    a few centimetres apart count as two, and no distance is returned.  The
    published pairs are offset for confidentiality, so a disagreement is not
    evidence of a move or of an error, and agreement does not verify a location.

    Examples
    --------
    >>> from lsms_library.cluster_agreement import cluster_coordinate_agreement
    >>> n = cluster_coordinate_agreement('Ethiopia')            # doctest: +SKIP
    >>> (n.distinct_pairs > 1).groupby('t').sum()               # doctest: +SKIP
    """
    if isinstance(country, str):
        from .country import Country
        country = Country(country)
    wanted = list(country.waves if waves is None else
                  [waves] if isinstance(waves, str) else waves)
    unknown = [w for w in wanted if w not in country.waves]
    if unknown:
        raise ValueError(f"{country.name} has no wave {unknown}; it has {list(country.waves)}")
    counts, refused = {}, {}
    for w in wanted:
        frame = country[w].grab_data("cluster_features")
        if frame is not None and "t" not in [*frame.index.names, *frame.columns]:
            frame = frame.assign(t=w)
        try:
            if frame is None or not len(frame):
                raise ValueError("there are no cluster_features rows")
            counts[w] = count_agreement(frame)
        except ValueError as exc:
            refused.setdefault(str(exc), []).append(w)
    if refused or not counts:
        raise ValueError(
            f"{country.name}: household agreement cannot be counted: "
            + "; ".join(f"{', '.join(ws)}: {why}" for why, ws in refused.items())
            + f". Waves that can be counted: {list(counts)}")
    out = pd.concat(counts.values()).sort_index()
    out.attrs["households_without_cluster"] = {
        t: n for part in counts.values()
        for t, n in part.attrs["households_without_cluster"].items()}
    return out
