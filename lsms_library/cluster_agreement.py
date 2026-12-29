"""How far the households of a sampling cluster agree on where it is (GH #2241).

``cluster_features`` serves one coordinate pair per cluster: that of its most
complete household row (GH #871).  Where the released household pairs of a
cluster disagree, the served table cannot say so, because the other rows are
gone.  :func:`cluster_coordinate_agreement` counts them on the household rows,
before the selection.  It returns counts only and no coordinate.

It answers only for the waves in :data:`COUNTABLE`, whose rows were checked
against the raw files.  The rows it reads come after the country's own
processing, which in some waves blanks a household's pair, joins one pair to a
whole cluster or carries it from another wave.  Counting those would report
agreement where the raw files disagree, so every other wave is refused, with
its reason, before any data are read.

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

from ._pooled import refuse_pooled

if TYPE_CHECKING:
    from .country import Country

__all__ = ["COUNTABLE", "cluster_coordinate_agreement", "count_agreement"]

_PAIR = ["Latitude", "Longitude"]

#: The columns returned, in order.
COLUMNS = ["households", "households_with_pair", "distinct_pairs"]

_ETHIOPIA = ("the household geovariables file, joined on the household; recounted from the "
             "raw covers and geovariables, cluster by cluster")
_NIGERIA = ("the household geovariables file, joined on the household; "
            "recounted from each round's raw cover and geovariables, cluster by cluster")

#: The waves that can be counted, with the evidence.  A wave belongs here only
#: when every household's pair in its ``cluster_features`` rows has been found
#: equal to the pair its raw file releases (ledger
#: ``cluster-agreement-20261223.md``).  Changing how one of these waves builds
#: its pairs means checking it again.
COUNTABLE: dict[str, dict[str, str]] = {
    "Ethiopia": dict.fromkeys(
        ("2011-12", "2013-14", "2015-16", "2018-19", "2021-22"), _ETHIOPIA),
    "Nigeria": dict.fromkeys(
        ("2010Q3", "2011Q1", "2012Q3", "2013Q1", "2015Q3", "2016Q1", "2018Q3", "2019Q1",
         "2023Q3", "2024Q1"), _NIGERIA),
    "Malawi": {"2010-11": "householdgeovariables.dta, joined one to one on case_id; every "
                          "household's pair equals the raw one"},
    "Niger": {"2021-22": "the household cover's own GPS__Latitude and GPS__Longitude; every "
                         "household's pair equals the raw one"},
}

_NO_HOUSEHOLD = "the cluster_features rows do not name the household"
_NO_PAIR = "cluster_features has no coordinates"
_NO_ROWS = "there are no cluster_features rows"
_BLANKED = ("the pair of a panel household that is not at its baseline cluster's point is "
            "blanked (GH #1260), so the pairs left agree by construction")
_ALL = "all"

#: Why the other waves examined cannot be counted; ``_ALL`` covers the rest of a
#: country's waves.  A wave in neither table is refused as unchecked.
REFUSED: dict[str, dict[str, str]] = {
    "Malawi": {"2004-05": _NO_PAIR, "2013-14": _BLANKED, "2016-17": _BLANKED,
               "2019-20": _BLANKED, "2024-25": _NO_PAIR},
    "Burkina_Faso": {
        "2014": _NO_PAIR,
        "2018-19": "the pairs are one point per cluster, joined to all its households",
        "2021-22": "the pairs are carried from the 2018-19 wave (GH #1057), one per cluster; "
                   "the cross-section's own household pairs are not used"},
    "Niger": {"2011-12": _NO_HOUSEHOLD, "2014-15": _NO_PAIR, "2018-19": _NO_HOUSEHOLD},
    "Uganda": {_ALL: _NO_HOUSEHOLD},
    "Tanzania": {_ALL: _NO_PAIR},
    "CotedIvoire": {"2018-19": _NO_HOUSEHOLD, "2021-22": _NO_HOUSEHOLD, _ALL: _NO_PAIR},
    **{c: {_ALL: _NO_HOUSEHOLD} for c in ("Mali", "Benin", "Togo", "Senegal", "Guinea-Bissau")},
    **{c: {_ALL: _NO_PAIR} for c in ("GhanaLSS", "Kazakhstan", "Cambodia", "South Africa",
                                     "Tajikistan")},
    "Liberia": {"2018-19": _NO_PAIR, _ALL: _NO_ROWS},
    "Albania": {_ALL: _NO_ROWS},
}
_UNCHECKED = "its pairs have not been checked against the raw files"


def _why_not(country: str, wave: str) -> str | None:
    """The reason *wave* cannot be counted, or None where it can."""
    if wave in COUNTABLE.get(country, {}):
        return None
    reasons = REFUSED.get(country, {})
    return reasons.get(wave) or reasons.get(_ALL) or _UNCHECKED


def count_agreement(frame: pd.DataFrame) -> pd.DataFrame:
    """Counts per ``(t, v)`` from a household-grain ``cluster_features`` frame.

    *frame* is what ``Country(c)[wave].grab_data('cluster_features')`` returns:
    ``t``, ``v`` and ``i`` as index levels or columns, with ``Latitude`` and
    ``Longitude``.  See :func:`cluster_coordinate_agreement` for the columns.
    A frame without one of these, or with a row naming no household, raises
    ``ValueError``: counts made without them would read as agreement.  It counts
    the frame it is given and cannot tell whether those pairs are the released
    ones; :data:`COUNTABLE` records where they are.
    """
    refuse_pooled(frame, "count_agreement", "cluster and household ids are local to one")
    levels = [n for n in frame.index.names if n is not None and n not in frame.columns]
    flat = frame.reset_index(levels) if levels else frame
    missing = [c for c in ("t", "v", "i", *_PAIR) if c not in flat.columns]
    if missing:
        raise ValueError(f"the cluster_features rows have no {', '.join(missing)}")
    flat = flat[["t", "v", "i", *_PAIR]].reset_index(drop=True)
    if flat["i"].isna().any():
        raise ValueError(f"{int(flat['i'].isna().sum())} of the cluster_features rows "
                         f"name no household")
    # A household that names no cluster belongs to none; it is counted aside.
    unplaced = flat["v"].isna()
    no_cluster = {str(t): int(n)
                  for t, n in flat[unplaced].groupby("t", observed=True)["i"].nunique().items()}
    flat = flat[~unplaced]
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

    Only the waves in :data:`COUNTABLE` can be counted: Ethiopia and Nigeria
    (every wave), Malawi 2010-11 and Niger 2021-22.

    Parameters
    ----------
    country : Country or str
        E.g. ``'Ethiopia'``.
    waves : iterable of str, optional
        Entries of ``Country.waves``; every wave by default, which raises for a
        country with a wave that cannot be counted.

    Returns
    -------
    DataFrame
        Index ``(t, v)``, the keys of ``cluster_features``.  Columns:

        - ``households``: households of the cluster in the rows behind
          ``cluster_features``, which can be fewer than in ``sample()``
          (Ethiopia, see its ``CONTENTS.org``);
        - ``households_with_pair``: those with both a latitude and a longitude;
        - ``distinct_pairs``: how many different pairs those households hold.

        ``distinct_pairs`` is 0 where no household has a pair, 1 where all that
        have one agree, and 2 or more where they do not.  A cluster of one
        household cannot disagree: filter on ``households > 1`` (2,105 of
        Nigeria's 7,128 cluster-rounds have one).
        ``households_with_pair < households`` says that some have none.
        ``attrs['households_without_cluster']`` counts, per ``t``, households
        whose cluster is not recorded, which are in no row.

    Raises
    ------
    ValueError
        A requested wave cannot be counted, no wave is requested, or the
        country has no such wave.  The message gives each refused wave's reason
        and lists every wave of the country that can be counted.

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
    if not wanted:
        raise ValueError(f"{country.name}: no wave was asked for")
    refused: dict[str, list[str]] = {}
    for w in wanted:
        why = _why_not(country.name, w)
        if why is not None:
            refused.setdefault(why, []).append(w)
    if refused:
        raise ValueError(
            f"{country.name}: household agreement cannot be counted: "
            + "; ".join(f"{', '.join(ws)}: {why}" for why, ws in refused.items())
            + f". Waves of {country.name} that can be counted: "
            + (", ".join(w for w in country.waves if w in COUNTABLE.get(country.name, {}))
               or "none"))
    counts = {}
    for w in dict.fromkeys(wanted):
        frame = country[w].grab_data("cluster_features")
        if frame is None or not len(frame):
            raise ValueError(f"{country.name} {w}: {_NO_ROWS}")
        if "t" not in [*frame.index.names, *frame.columns]:
            frame = frame.assign(t=w)
        try:
            counts[w] = count_agreement(frame)
        except ValueError as exc:
            raise ValueError(f"{country.name} {w}: {exc}") from exc
    out = pd.concat(counts.values()).sort_index()
    out.attrs["households_without_cluster"] = {
        t: n for part in counts.values()
        for t, n in part.attrs["households_without_cluster"].items()}
    return out
