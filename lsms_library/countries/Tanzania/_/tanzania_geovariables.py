"""Source-qualified geovariables and UPD bridge for Tanzania GH #449.

The pure extraction and bridge take caller-supplied frames. The two wave
scripts call the adapter at the end of this module to read exact tracked
sources and prepare raw-ID frames for the framework's once-only walk.
"""
from collections import Counter
from dataclasses import dataclass, field
from numbers import Real
from types import MappingProxyType
from typing import NamedTuple
import warnings

import pandas as pd

from lsms_library.countries.Tanzania._.tanzania_nps_plots import derive_corrected_y3_hhid


HHID_CORRECTION = "Tanzania::household_geovariables::y3-hhid-upd-correction"


class NativeField(NamedTuple):
    name: str
    concept: str
    unit: str


# Tuple fields are also deterministic inputs to the existing build hash.
class GeoSource(NamedTuple):
    round: int
    wave: str
    catalog: int
    release: str
    member: str
    md5: str
    size: int
    household_key: str
    fields: tuple[NativeField, ...]
    plot_key: str | None = None

    @property
    def path(self):
        return f"Tanzania/2008-15/Data/NPS-R{self.round}/{self.member}"

    @property
    def keys(self):
        return (self.household_key, self.plot_key) if self.plot_key else (self.household_key,)

    @property
    def columns(self):
        return self.keys + tuple(f.name for f in self.fields)


_ROAD_AND_POPULATION = (
    NativeField("dist01", "nearest_major_road", "km"),
    NativeField("dist02", "nearest_population_centre_over_20000", "km"),
)
_ELEVATION_AND_SLOPE = (
    NativeField("soil01", "household_elevation", "m"),
    NativeField("soil02", "household_slope", "%"),
)
_BORDER_THEN_HQ = (
    NativeField("dist04", "nearest_border_crossing", "km"),
    NativeField("dist05", "district_residence_headquarters", "km"),
)

# Field names are local to each member. In particular W3 reverses dist04/05,
# W1 does not say "agricultural market", and plot dist01 is not HH dist01.
_SOURCES = (
    GeoSource(1, "2008-09", 76, "TZA_2008_NPS-R1_v03_M",
              "HH.Geovariables_Y1.dta", "a4c17010a1f9f25101868df5502d24fc", 514092,
              "hhid", _ROAD_AND_POPULATION +
              (NativeField("dist03", "nearest_market", "km"),) +
              _BORDER_THEN_HQ + _ELEVATION_AND_SLOPE),
    # The archived Stata ZIP was v02 under the v03 catalogue. The sealed
    # revised2 member's own header confirms the distance and unit. Its precise
    # fieldwork universe is not established by that header.
    GeoSource(1, "2008-09", 76, "TZA_2008_NPS-R1_v03_M",
              "Plot.Geovariables_Y1_revised2.dta", "c4da0c356b28ebfd745697996f2a0aa9", 21401,
              "hhid", (NativeField("dist01", "plot_to_household_distance", "km"),),
              plot_key="plotnum"),
    GeoSource(2, "2010-11", 1050, "TZA_2010_NPS-R2_v03_M",
              "HH.Geovariables_Y2.dta", "272ee4ce45e77c5e4786da59307af0b2", 660387,
              "y2_hhid", _ROAD_AND_POPULATION +
              (NativeField("dist03", "nearest_agricultural_market", "km"),) +
              _BORDER_THEN_HQ + _ELEVATION_AND_SLOPE),
    GeoSource(2, "2010-11", 1050, "TZA_2010_NPS-R2_v03_M",
              "Plot.Geovariables_Y2.dta", "53b22efb8fca37227a1844f600de290d", 156656,
              "y2_hhid", (NativeField("dist01", "plot_to_household_distance", "km"),),
              plot_key="plotnum"),
    GeoSource(3, "2012-13", 2252, "TZA_2012_NPS-R3_v01_M",
              "HouseholdGeovars_Y3.dta", "255b31633e2b54ec44f9d7fc45ce62b5", 904772,
              "y3_hhid", _ROAD_AND_POPULATION + (
                  NativeField("dist03", "nearest_agricultural_market", "km"),
                  NativeField("dist04", "district_residence_headquarters", "km"),
                  NativeField("dist05", "nearest_border_crossing", "km"),
              ) + _ELEVATION_AND_SLOPE),
    GeoSource(3, "2012-13", 2252, "TZA_2012_NPS-R3_v01_M",
              "PlotGeovars_Y3.dta", "e5766e507febbd369f45832c8fa45f72", 164678,
              "y3_hhid", (
                  NativeField("plot01", "plot_to_household_distance", "km"),
                  NativeField("plot02", "plot_slope", "%"),
                  NativeField("plot03", "plot_elevation", "m"),
                  NativeField("plot04", "plot_potential_wetness", "index"),
              ), plot_key="plotnum"),
)
SOURCES = MappingProxyType({spec.path: spec for spec in _SOURCES})


def sources_for_wave(wave):
    """Declare physical sources for the given logical wave, regardless of folder."""
    return tuple(spec for spec in _SOURCES if spec.wave == wave)


@dataclass(frozen=True)
class NativeGeovariables:
    source: GeoSource
    rows: pd.DataFrame = field(repr=False)


def extract_native(source_path, frame):
    """Project a caller-supplied frame without any normalization or row deletion.

    The exact, countries-relative path identifies the admitted manifest entry.
    The caller's future IO adapter must bind the payload to that entry's
    managed pointer. This function cannot authenticate the bytes of a frame.
    Reset the input index and attributes, which are not source fields.
    """
    spec = SOURCES.get(source_path)
    if spec is None:
        raise ValueError("unadmitted Tanzania geovariables member")
    rows = _project(frame, spec.columns, spec.member)
    return NativeGeovariables(spec, rows)


def _project(frame, columns, source):
    if not frame.columns.is_unique:
        raise ValueError(f"{source}: duplicate source column names")
    missing = [name for name in columns if name not in frame]
    if missing:
        raise ValueError(f"{source}: missing required columns: {', '.join(missing)}")
    projected = frame.loc[:, list(columns)].reset_index(drop=True)
    projected.attrs.clear()
    return projected


@dataclass(frozen=True)
class ReviewRow:
    # Zero-based source position refers to the unchanged allowlisted native row.
    position: int
    reasons: tuple[str, ...]


@dataclass(frozen=True)
class BridgeResult:
    source: GeoSource
    admitted: pd.DataFrame = field(repr=False)
    admitted_positions: tuple[int, ...]
    review: tuple[ReviewRow, ...] = field(repr=False)
    cover_review: tuple[ReviewRow, ...] = field(repr=False)
    corrected_positions: tuple[int, ...] = field(default=(), repr=False)


def _text_key(value):
    # Do not guess how to recover stripped whitespace, leading zeros or a
    # Stata numeric from any other representation.
    return isinstance(value, str) and bool(value) and all(c.isprintable() and not c.isspace()
                                                        for c in value)


def _plot_key(value):
    # Plot numbers may arrive as textual keys or numeric integral codes.
    # No conversion: "01", "1", and 1 are not interchangeable.
    return _text_key(value) or (isinstance(value, Real) and not isinstance(value, bool)
                                and value >= 0 and value % 1 == 0)


def _cover_keys(cover, round_number):
    cover = _project(cover, ("round", "r_hhid"), "UPD cover")
    keys, review = set(), []
    for pos, (rd, hhid) in enumerate(cover.itertuples(index=False, name=None)):
        reasons = []
        if not isinstance(rd, Real) or isinstance(rd, bool) or rd not in (1, 2, 3, 4):
            reasons.append("malformed_cover_round")
        if not _text_key(hhid):
            reasons.append("malformed_cover_household_key")
        if reasons:
            review.append(ReviewRow(pos, tuple(reasons)))
        elif rd == round_number:
            # The same interviewed household belongs to multiple descendant
            # UPHI lines. Identical cover membership is one exact join key.
            keys.add(hhid)
    return keys, tuple(review)


def _ambiguous_keys(cover_keys, wave_map):
    # Check whether the committed map can collide within the interviewed wave
    # before the framework normalizer sees the rows. Check the entire cover,
    # even when the other household is not in the geo source or its plots
    # have different numbers. This does not rename any dataframe.
    counts = Counter(wave_map.get(key, key) for key in cover_keys)
    return {key for key in cover_keys if counts[wave_map.get(key, key)] > 1}


def bridge_native(native, upd_cover, updated_ids):
    """Match keys exactly in the same-round UPD cover after the two
    published W3 household corrections. Plot keys are never corrected.

    Return a partition of input positions. Admitted rows have raw i equal to
    r_hhid. They deliberately carry neither v nor an id_converted flag.
    Keep review positions/reasons private, with the projected native frame
    as the key/measurement witness. No records or sensitive fields are logged.
    """
    spec, rows = native.source, native.rows
    cover_keys, cover_review = _cover_keys(upd_cover, spec.round)
    wave_map = updated_ids.get(spec.wave, {})
    if any(not _text_key(key) or not _text_key(target)
           for key, target in wave_map.items()):
        raise ValueError("invalid Tanzania committed household mapping key or target")
    ambiguous = _ambiguous_keys(cover_keys, wave_map)
    keys = list(rows.loc[:, list(spec.keys)].itertuples(index=False, name=None))
    flags = [(_text_key(k[0]), not spec.plot_key or _plot_key(k[1])) for k in keys]
    multiplicities = Counter(k for k, (hh_ok, plot_ok) in zip(keys, flags) if hh_ok and plot_ok)
    corrections = {}
    if spec.round == 3 and spec.plot_key is None:
        # NPS UPD guide p. 14, WB2252 household member only. A destination
        # already used by another native row or an old key still in the
        # cover would contradict the two published cross-release changes.
        for (original,) in multiplicities:
            corrected = derive_corrected_y3_hhid(original)
            if corrected != original:
                if original in cover_keys or (corrected,) in multiplicities:
                    raise ValueError("conflicting W3 household geovariables correction")
                corrections[original] = corrected
    admitted, review = [], []
    for pos, (key, (hh_ok, plot_ok)) in enumerate(zip(keys, flags)):
        reasons = []
        hhid = corrections.get(key[0], key[0]) if hh_ok else None
        if not hh_ok:
            reasons.append("malformed_household_key")
        elif hhid not in cover_keys:
            reasons.append("unmatched_cover_key")
        elif hhid in ambiguous:
            reasons.append("ambiguous_canonical_household")
        if not plot_ok:
            reasons.append("malformed_plot_key")
        if hh_ok and plot_ok and multiplicities[key] > 1:
            reasons.append("duplicate_native_key")
        if reasons:
            review.append(ReviewRow(pos, tuple(reasons)))
        else:
            admitted.append(pos)
    out = rows.iloc[admitted].rename(columns={spec.household_key: "i"})
    corrected_positions = tuple(p for p in admitted if keys[p][0] in corrections)
    if corrected_positions:
        out["i"] = out["i"].replace(corrections)
    levels = ["t", "i"]
    if spec.plot_key:
        out = out.rename(columns={spec.plot_key: "plot_id"})
        levels.append("plot_id")
    out = out.assign(t=spec.wave).set_index(levels)
    if not out.index.is_unique:
        raise ValueError("Tanzania geovariables bridge produced duplicate output keys")
    return BridgeResult(spec, out, tuple(admitted), tuple(review), cover_review,
                        corrected_positions)


# Serving names denote concepts, not the source's per-member numbering.
_PUBLIC_FIELDS = {
    "household_geovariables": {
        "nearest_major_road": "DistanceToMajorRoad",
        "nearest_population_centre_over_20000": "DistanceToPopulationCentreOver20000",
        "nearest_market": "DistanceToMarket",
        "nearest_agricultural_market": "DistanceToAgriculturalMarket",
        "nearest_border_crossing": "DistanceToBorderCrossing",
        "district_residence_headquarters": "DistanceToDistrictHeadquarters",
        "household_elevation": "HouseholdElevation",
        "household_slope": "HouseholdSlope",
    },
    "plot_geovariables": {
        "plot_to_household_distance": "PlotDistanceToHousehold",
        "plot_slope": "PlotSlope",
        "plot_elevation": "PlotElevation",
        "plot_potential_wetness": "PlotWetnessIndex",
    },
}
_COVER_NAME = "upd4_hh_a.dta"
_COVER_CHECKSUM = "dd8133164050755f4e2e33d37f08daa3"


class GeovariablesBridgeWarning(UserWarning):
    """An eligible input has rows withheld by the exact UPD bridge."""


def _read_selected(wave, path, columns, checksum):
    try:
        return wave.sources.read(f"Data/{path}", columns=columns, checksum=checksum)
    except Exception as exc:
        # Source metadata is safe to diagnose; never relay a parser's values
        # from the full native member, which can contain coordinate fields.
        raise RuntimeError(
            f"{wave.name}: geovariables input {path} unavailable or invalid "
            f"({type(exc).__name__})"
        ) from None


def read_and_bridge(wave, spec, cover, updated_ids):
    """Return the projected source and private review positions for one member."""
    if wave.year != spec.wave or SOURCES.get(spec.path) != spec:
        raise ValueError("geovariables source does not belong to the declared wave")
    path = spec.path.split("/Data/", 1)[1]
    native = extract_native(spec.path, _read_selected(wave, path, spec.columns, spec.md5))
    return native, bridge_native(native, cover, updated_ids)


def _serving_fields(result, table):
    spec = result.source
    columns = _PUBLIC_FIELDS[table]
    native_names = {f.name: columns[f.concept] for f in spec.fields}
    out = result.admitted.rename(columns=native_names).reindex(columns=list(columns.values()))
    if spec.plot_key:
        # The parquet writer cannot preserve a mixed-type axis. Keep the
        # native text spelling, render numeric plot codes as integers, and
        # refuse any collision before the generic writer/finalizer see it.
        out = out.reset_index()
        out["plot_id"] = pd.array(
            [p if isinstance(p, str) else str(int(p)) for p in out["plot_id"]],
            dtype="string",
        )
        out = out.set_index(["t", "i", "plot_id"])
        if not out.index.is_unique:
            raise ValueError(f"{spec.member}: ambiguous plot keys in the public text index")
    for name in _PUBLIC_FIELDS[table].values():
        try:
            out[name] = out[name].astype("Float64")
        except (ValueError, TypeError, OverflowError):
            raise ValueError(f"{spec.member}: invalid numeric field for {name}") from None
    # Provenance, not imputed measurement. This keeps an admitted, key-only
    # observation in the standard finalizer even when all covariates are NA.
    out.insert(0, "SourceMember", pd.array([f"{spec.catalog}/{spec.member}"] * len(out),
                                          dtype="string"))
    if result.corrected_positions:
        out["Derivation"] = pd.array(
            [HHID_CORRECTION if p in result.corrected_positions else pd.NA
             for p in result.admitted_positions], dtype="string")
    return out


def inputs_y3_hhid_correction(wave):
    """Return the recorded key of each admitted W3 correction at raw (t, i)."""
    from lsms_library.country import Country

    spec = next(s for s in _SOURCES if s.round == 3 and s.plot_key is None)
    if wave != spec.wave:
        raise ValueError("the household geovariables correction is specific to 2012-13")
    country = Country("Tanzania", preload_panel_ids=False)
    cover = _read_selected(country[wave], _COVER_NAME, ("round", "r_hhid"), _COVER_CHECKSUM)
    native, result = read_and_bridge(country[wave], spec, cover, country.updated_ids)
    raw = native.rows.iloc[list(result.corrected_positions)][[spec.household_key]].copy()
    raw["member"] = f"{spec.catalog}/{spec.member}"
    raw.index = result.admitted.index[
        [p in result.corrected_positions for p in result.admitted_positions]]
    return raw


def _report_review(native, result):
    reasons = Counter(reason for row in result.review for reason in row.reasons)
    if reasons or result.cover_review:
        totals = ", ".join(f"{reason}={n}" for reason, n in sorted(reasons.items())) or "none"
        warnings.warn(
            f"{result.source.wave}/{result.source.member}: geovariables bridge "
            f"admitted {len(result.admitted)} of {len(native.rows)} rows, "
            f"held {len(result.review)} for review ({totals}); "
            f"unusable whole-cover keys={len(result.cover_review)}",
            GeovariablesBridgeWarning, stacklevel=3)


def build_geovariables(table, data_members, cover_member):
    """Build one physical script output for the three declared logical visits.

    The scripts name their DVC dependencies literally for existing cache
    fingerprinting. Both declarations must agree with the sealed manifest
    before any IO. Only Country/Feature assembly walks IDs.
    """
    from lsms_library.country import Country

    if table not in _PUBLIC_FIELDS:
        raise ValueError("unregistered Tanzania geovariables table")
    plot = table == "plot_geovariables"
    sources = [spec for spec in _SOURCES if (spec.plot_key is not None) == plot]
    if (tuple(data_members) != tuple(s.path.split("/Data/", 1)[1] for s in sources)
            or cover_member != _COVER_NAME):
        raise ValueError(f"Tanzania/{table}: script sources do not match the sealed manifest")

    country = Country("Tanzania", preload_panel_ids=False)
    eligibility = country.resources.get("Logical Table Waves", {}).get(table, ())
    if tuple(eligibility) != tuple(s.wave for s in sources):
        raise ValueError(f"Tanzania/{table}: eligibility does not match the sealed manifest")

    # One UPD cover, shared by the three logical rounds. W4 cover rows are
    # never evidence of geovariables eligibility. No sample/roster is read.
    cover = _read_selected(country[sources[0].wave], cover_member,
                           ("round", "r_hhid"), _COVER_CHECKSUM)
    updated_ids = country.updated_ids
    if updated_ids is None:
        raise RuntimeError(f"Tanzania/{table}: missing committed household ID map")

    frames = []
    for spec in sources:
        native, result = read_and_bridge(country[spec.wave], spec, cover, updated_ids)
        _report_review(native, result)
        if not len(result.admitted):
            raise ValueError(f"{spec.wave}/{spec.member}: no admissible geovariables keys")
        frames.append(_serving_fields(result, table))
    return pd.concat(frames, verify_integrity=True)
