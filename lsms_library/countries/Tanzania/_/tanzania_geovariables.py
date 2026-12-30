"""Source-qualified geovariables and UPD bridge for Tanzania GH #449 / #2290.

The pure extraction, bridge, cluster-offset join, and verified `same location`
coordinate carry-forward helpers take caller-supplied frames. The wave scripts
call the adapters at the end of this module to read exact tracked sources and
prepare raw-ID frames for the framework's once-only walk.
"""
from collections import Counter
from dataclasses import dataclass, field
from numbers import Real
from types import MappingProxyType
from typing import NamedTuple
import warnings

import pandas as pd

from lsms_library.countries.Tanzania._ import tanzania_residence as _residence
from lsms_library.countries.Tanzania._.tanzania_nps_plots import derive_corrected_y3_hhid
from lsms_library.local_tools import format_id


HHID_CORRECTION = "Tanzania::household_geovariables::y3-hhid-upd-correction"
CARRIED_FROM_2012_13 = "Tanzania::household_geovariables::point-carried-from-2012-13"
CARRIED_FROM_2014_15 = "Tanzania::household_geovariables::point-carried-from-2014-15"

OFFSET_BASIS_EA = "enumeration area"
HOUSEHOLD_WAVES = ("2008-09", "2010-11", "2012-13", "2014-15", "2019-20", "2020-21")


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
    offset_basis: str | None = None

    @property
    def path(self):
        return f"Tanzania/2008-15/Data/NPS-R{self.round}/{self.member}"

    @property
    def keys(self):
        return (self.household_key, self.plot_key) if self.plot_key else (self.household_key,)

    @property
    def columns(self):
        return self.keys + tuple(f.name for f in self.fields)


class ClusterOffsetSource(NamedTuple):
    round: int
    wave: str
    catalog: int
    release: str
    member: str
    md5: str
    size: int
    cluster_key: str
    fields: tuple[NativeField, ...]
    offset_basis: str

    @property
    def path(self):
        return f"Tanzania/2008-15/Data/NPS-R{self.round}/{self.member}"

    @property
    def columns(self):
        return (self.cluster_key,) + tuple(f.name for f in self.fields)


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
_MODIFIED_COORDS = (
    NativeField("lat_modified", "latitude", "deg"),
    NativeField("lon_modified", "longitude", "deg"),
)
_Y3_MODIFIED_COORDS = (
    NativeField("lat_dd_mod", "latitude", "deg"),
    NativeField("lon_dd_mod", "longitude", "deg"),
)

# Field names are local to each member. In particular W3 reverses dist04/05,
# W1 does not say "agricultural market", and plot dist01 is not HH dist01.
# W1's Stata variable labels state 'EA Latitude Modified' / 'EA Longitude
# Modified' (1 point per EA across 409 EAs -> 'enumeration area'). W2 and W3
# label coordinates 'GPS Latitude Modified' and mix EA offsets (stayers) with
# household offsets (movers/split-offs) without a per-row offset-type column,
# so OffsetBasis stays NA on W2 and W3.
_SOURCES = (
    GeoSource(1, "2008-09", 76, "TZA_2008_NPS-R1_v03_M",
              "HH.Geovariables_Y1.dta", "a4c17010a1f9f25101868df5502d24fc", 514092,
              "hhid", _ROAD_AND_POPULATION +
              (NativeField("dist03", "nearest_market", "km"),) +
              _BORDER_THEN_HQ + _ELEVATION_AND_SLOPE + _MODIFIED_COORDS,
              offset_basis=OFFSET_BASIS_EA),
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
              _BORDER_THEN_HQ + _ELEVATION_AND_SLOPE + _MODIFIED_COORDS),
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
              ) + _ELEVATION_AND_SLOPE + _Y3_MODIFIED_COORDS),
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

# WB 2862 NPS-R4 Refresh cluster-centroid offset file (419 EAs).
R4_EA_OFFSET = ClusterOffsetSource(
    4, "2014-15", 2862, "TZA_2014_NPS-R4_v03_M",
    "npsy4.ea.offset.dta", "502955f5f3985de52b78abf2abffbd80", 12171,
    "clusterid", _MODIFIED_COORDS, offset_basis=OFFSET_BASIS_EA,
)


def sources_for_wave(wave):
    """Declare direct physical geovariables sources for the given logical wave."""
    direct = tuple(spec for spec in _SOURCES if spec.wave == wave)
    if wave == R4_EA_OFFSET.wave:
        return direct + (R4_EA_OFFSET,)
    return direct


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


def extract_cluster_offset(source_path, frame):
    """Project a caller-supplied cluster-offset frame for NPS-R4 Refresh."""
    if source_path != R4_EA_OFFSET.path:
        raise ValueError("unadmitted Tanzania cluster offset member")
    return _project(frame, R4_EA_OFFSET.columns, R4_EA_OFFSET.member)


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


def _validated_wave_map(updated_ids, wave):
    wave_map = updated_ids.get(wave, {})
    if any(not _text_key(key) or not _text_key(target)
           for key, target in wave_map.items()):
        raise ValueError("invalid Tanzania committed household mapping key or target")
    return wave_map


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
    wave_map = _validated_wave_map(updated_ids, spec.wave)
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
        "latitude": "Latitude",
        "longitude": "Longitude",
    },
    "plot_geovariables": {
        "plot_to_household_distance": "PlotDistanceToHousehold",
        "plot_slope": "PlotSlope",
        "plot_elevation": "PlotElevation",
        "plot_potential_wetness": "PlotWetnessIndex",
    },
}
_HH_NUMERIC_COLUMNS = tuple(_PUBLIC_FIELDS["household_geovariables"].values())
_HH_SERVING_COLUMNS = ("SourceMember",) + _HH_NUMERIC_COLUMNS + ("OffsetBasis", "Derivation")

_COVER_NAME = "upd4_hh_a.dta"
_COVER_CHECKSUM = "dd8133164050755f4e2e33d37f08daa3"
_COVER_R4_COLUMNS = ("round", "r_hhid", "clusterid", "ha_07_1", "ha_09", "ha_10", "ha_11")

_COVER_2019_NAME = "HH_SEC_A.dta"
_COVER_2019_CHECKSUM = "9179d7f5e7621d642b79034cf9cec238"
_COVER_2019_COLUMNS = ("sdd_hhid", "y4_hhid", "hh_a10", "hh_tracking_status", "loc_info")

_COVER_2020_NAME = "hh_sec_a.dta"
_COVER_2020_CHECKSUM = "61548b85a2bc9bf4ee85408a7b7cbfbc"
_COVER_2020_COLUMNS = ("y5_hhid", "y4_hhid", "hh_a10", "tracking_class",
                       "hh_tracking_status", "loc_info")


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
    if table == "household_geovariables":
        if spec.offset_basis is not None:
            has_point = out["Latitude"].notna() & out["Longitude"].notna()
            out["OffsetBasis"] = pd.array(
                [spec.offset_basis if ok else pd.NA for ok in has_point], dtype="string")
        else:
            out["OffsetBasis"] = pd.array([pd.NA] * len(out), dtype="string")
        if result.corrected_positions:
            out["Derivation"] = pd.array(
                [HHID_CORRECTION if p in result.corrected_positions else pd.NA
                 for p in result.admitted_positions], dtype="string")
        else:
            out["Derivation"] = pd.array([pd.NA] * len(out), dtype="string")
        out = out.reindex(columns=list(_HH_SERVING_COLUMNS))
    elif result.corrected_positions:
        out["Derivation"] = pd.array(
            [HHID_CORRECTION if p in result.corrected_positions else pd.NA
             for p in result.admitted_positions], dtype="string")
    return out


def _empty_household_frame():
    data = {col: pd.array([], dtype="Float64") for col in _HH_NUMERIC_COLUMNS}
    data["SourceMember"] = pd.array([], dtype="string")
    data["OffsetBasis"] = pd.array([], dtype="string")
    data["Derivation"] = pd.array([], dtype="string")
    idx = pd.MultiIndex.from_arrays(
        [pd.Index([], dtype="object", name="t"), pd.Index([], dtype="object", name="i")]
    )
    return pd.DataFrame(data, index=idx).reindex(columns=list(_HH_SERVING_COLUMNS))


def _format_household_points(wave, ids, lat, lon, source_member, offset_basis=None,
                             derivation=None):
    if not len(ids):
        return _empty_household_frame()
    n = len(ids)
    lat_arr = pd.array(pd.to_numeric(lat, errors="raise"), dtype="Float64")
    lon_arr = pd.array(pd.to_numeric(lon, errors="raise"), dtype="Float64")
    data = {col: pd.array([pd.NA] * n, dtype="Float64") for col in _HH_NUMERIC_COLUMNS}
    data["Latitude"] = lat_arr
    data["Longitude"] = lon_arr
    data["SourceMember"] = pd.array([source_member] * n, dtype="string")
    if offset_basis is not None:
        has_point = (~pd.isna(lat_arr)) & (~pd.isna(lon_arr))
        data["OffsetBasis"] = pd.array(
            [offset_basis if ok else pd.NA for ok in has_point], dtype="string")
    else:
        data["OffsetBasis"] = pd.array([pd.NA] * n, dtype="string")
    if derivation is not None:
        data["Derivation"] = pd.array([derivation] * n, dtype="string")
    else:
        data["Derivation"] = pd.array([pd.NA] * n, dtype="string")
    out = pd.DataFrame(data)
    out = out.assign(t=wave, i=list(ids)).set_index(["t", "i"])
    if not out.index.is_unique:
        raise ValueError(f"Tanzania/{wave}: duplicate output household keys")
    return out.reindex(columns=list(_HH_SERVING_COLUMNS))


def _dedup_upd_r4(upd_cover):
    """One row per interviewed Round 4 household from the UPD cover.

    Repeated descendant UPHI lines must agree on the residence/arm fields for
    every Round 4 household, and on ``clusterid`` for every Refresh household
    (``ha_07_1 == 2``).  Fifty-nine Extended households carry disputed cluster
    origins across UPHI lines (CONTENTS.org, GH #1441/#2591) and never join on
    ``clusterid`` here.
    """
    r4 = _project(upd_cover, _COVER_R4_COLUMNS, "UPD cover")
    r4 = r4[pd.to_numeric(r4["round"], errors="coerce").eq(4)].copy()
    bad = [hh for hh in r4["r_hhid"] if not _text_key(hh)]
    if bad:
        raise ValueError("UPD cover round 4 contains malformed household keys")
    if len(r4):
        check_cols = ["ha_07_1", "ha_09", "ha_10", "ha_11"]
        if r4.groupby("r_hhid")[check_cols].nunique(dropna=False).gt(1).any(axis=None):
            raise ValueError("UPD cover round 4 lines of one household disagree")
        ref = r4[pd.to_numeric(r4["ha_07_1"], errors="coerce").eq(2)]
        if len(ref) and ref.groupby("r_hhid")["clusterid"].nunique(dropna=False).gt(1).any():
            raise ValueError("UPD cover round 4 Refresh lines of one household disagree on clusterid")
    return r4.drop_duplicates("r_hhid").reset_index(drop=True)


def _cluster_offset_lookup(ea_offset):
    """Normalized clusterid -> (lat_modified, lon_modified) table."""
    off = extract_cluster_offset(R4_EA_OFFSET.path, ea_offset)
    cid = off[R4_EA_OFFSET.cluster_key].map(format_id)
    if cid.isna().any() or cid.eq("").any() or cid.duplicated().any():
        raise ValueError("npsy4.ea.offset: blank or duplicate clusterid")
    out = pd.DataFrame({
        "Latitude": pd.array(pd.to_numeric(off["lat_modified"], errors="raise"), dtype="Float64"),
        "Longitude": pd.array(pd.to_numeric(off["lon_modified"], errors="raise"), dtype="Float64"),
    }, index=pd.Index(cid.tolist(), name="clusterid"))
    return out


def build_r4_refresh_coordinates(upd_cover, ea_offset, updated_ids):
    """Join WB 2862 ``npsy4.ea.offset.dta`` onto 2014-15 Refresh households only."""
    r4 = _dedup_upd_r4(upd_cover)
    wave_map = _validated_wave_map(updated_ids, "2014-15")
    ambiguous = _ambiguous_keys(set(r4["r_hhid"]), wave_map)
    lookup = _cluster_offset_lookup(ea_offset)
    refresh = r4[pd.to_numeric(r4["ha_07_1"], errors="coerce").eq(2)].copy()
    refresh = refresh[~refresh["r_hhid"].isin(ambiguous)]
    if refresh.empty:
        return _empty_household_frame()
    refresh_cid = refresh["clusterid"].map(format_id)
    missing = ~refresh_cid.isin(lookup.index)
    if missing.any():
        raise ValueError(
            f"2014-15 Refresh: {int(missing.sum())} household(s) have no EA offset match"
        )
    matched = lookup.loc[refresh_cid.tolist()]
    return _format_household_points(
        "2014-15",
        refresh["r_hhid"].tolist(),
        matched["Latitude"].to_numpy(),
        matched["Longitude"].to_numpy(),
        f"{R4_EA_OFFSET.catalog}/{R4_EA_OFFSET.member}",
        offset_basis=R4_EA_OFFSET.offset_basis,
        derivation=None,
    )


def _w3_point_lookup(w3_admitted):
    """Extract raw-keyed (corrected y3_hhid -> Latitude, Longitude) from W3 admitted rows."""
    if isinstance(w3_admitted, BridgeResult):
        frame = w3_admitted.admitted
    else:
        frame = w3_admitted
    if "t" in (frame.index.names or []):
        frame = frame.xs("2012-13", level="t")
    lat_col = "Latitude" if "Latitude" in frame.columns else "lat_dd_mod"
    lon_col = "Longitude" if "Longitude" in frame.columns else "lon_dd_mod"
    pts = pd.DataFrame({
        "Latitude": pd.to_numeric(frame[lat_col], errors="raise").astype("Float64"),
        "Longitude": pd.to_numeric(frame[lon_col], errors="raise").astype("Float64"),
    }, index=frame.index)
    pts = pts[pts["Latitude"].notna() & pts["Longitude"].notna()]
    if not pts.index.is_unique:
        raise ValueError("2012-13 household geovariables donor keys are not unique")
    return pts


def _r4_extended_carried_records(upd_cover, w3_admitted, updated_ids):
    """Return Step-1 2014-15 Extended verified same-location carry-forward table."""
    r4 = _dedup_upd_r4(upd_cover)
    wave_map = _validated_wave_map(updated_ids, "2014-15")
    ambiguous = _ambiguous_keys(set(r4["r_hhid"]), wave_map)
    if r4.empty:
        return pd.DataFrame(columns=[
            "r_hhid", "ha_09", "ha_07_1", "ha_10", "ha_11",
            "donor_y3_hhid", "Latitude", "Longitude",
        ])
    status = _residence.derive_residence_status(
        _residence._codes(r4, _residence.QUESTIONS["2014-15"]),
        _residence._ids(r4["ha_09"]),
        "2014-15",
    )
    ext_same = r4[
        pd.to_numeric(r4["ha_07_1"], errors="coerce").eq(1)
        & status["ResidenceStatus"].eq(_residence.SAME)
        & ~r4["r_hhid"].isin(ambiguous)
    ].copy()
    ext_same["ha_09_clean"] = _residence._ids(ext_same["ha_09"])
    # Apply the published W3 UPD correction to ha_09 as well so 0419-001
    # (whose R4 form still records 1875-105, corrected to 1877-001 in W3;
    # CONTENTS.org) links to its admitted W3 geovariables record.
    ext_same["donor_y3_hhid"] = ext_same["ha_09_clean"].map(
        lambda k: derive_corrected_y3_hhid(k) if isinstance(k, str) else k
    )
    pts = _w3_point_lookup(w3_admitted)
    matched = ext_same[ext_same["donor_y3_hhid"].isin(pts.index)].copy()
    if matched.empty:
        return pd.DataFrame(columns=[
            "r_hhid", "ha_09", "ha_07_1", "ha_10", "ha_11",
            "donor_y3_hhid", "Latitude", "Longitude",
        ])
    coords = pts.loc[matched["donor_y3_hhid"].tolist()]
    matched["Latitude"] = coords["Latitude"].to_numpy()
    matched["Longitude"] = coords["Longitude"].to_numpy()
    return matched[[
        "r_hhid", "ha_09", "ha_07_1", "ha_10", "ha_11",
        "donor_y3_hhid", "Latitude", "Longitude",
    ]].reset_index(drop=True)


def _2019_carried_records(upd_cover, w3_admitted, cover_2019, updated_ids):
    """Return Step-2 2019-20 verified two-step same-location carry-forward table."""
    step1 = _r4_extended_carried_records(upd_cover, w3_admitted, updated_ids)
    c19 = _project(cover_2019, _COVER_2019_COLUMNS, _COVER_2019_NAME)
    bad = [hh for hh in c19["sdd_hhid"] if not _text_key(hh)]
    if bad or c19["sdd_hhid"].duplicated().any():
        raise ValueError("2019-20 cover contains blank, malformed, or duplicate sdd_hhid")
    wave_map = _validated_wave_map(updated_ids, "2019-20")
    ambiguous = _ambiguous_keys(set(c19["sdd_hhid"]), wave_map)
    if c19.empty or step1.empty:
        return pd.DataFrame(columns=[
            "sdd_hhid", "y4_hhid", "hh_a10", "hh_tracking_status", "loc_info",
            "r4_ha_09", "r4_ha_10", "r4_ha_11", "donor_y3_hhid", "Latitude", "Longitude",
        ])
    status = _residence.derive_residence_status(
        _residence._codes(c19, _residence.QUESTIONS["2019-20"]),
        _residence._ids(c19["y4_hhid"]),
        "2019-20",
    )
    same19 = c19[
        status["ResidenceStatus"].eq(_residence.SAME)
        & ~c19["sdd_hhid"].isin(ambiguous)
    ].copy()
    same19["y4_hhid_clean"] = _residence._ids(same19["y4_hhid"])
    # Strict two-step transitivity: join ONLY onto Step-1 2014-15 Extended
    # households that were ALSO `same location` in 2014-15 and carry a 2012-13 point.
    donor = step1.rename(columns={
        "ha_09": "r4_ha_09", "ha_10": "r4_ha_10", "ha_11": "r4_ha_11",
    }).set_index("r_hhid")
    matched = same19[same19["y4_hhid_clean"].isin(donor.index)].copy()
    if matched.empty:
        return pd.DataFrame(columns=[
            "sdd_hhid", "y4_hhid", "hh_a10", "hh_tracking_status", "loc_info",
            "r4_ha_09", "r4_ha_10", "r4_ha_11", "donor_y3_hhid", "Latitude", "Longitude",
        ])
    linked = donor.loc[matched["y4_hhid_clean"].tolist()]
    for col in ("r4_ha_09", "r4_ha_10", "r4_ha_11", "donor_y3_hhid", "Latitude", "Longitude"):
        matched[col] = linked[col].to_numpy()
    return matched[[
        "sdd_hhid", "y4_hhid", "hh_a10", "hh_tracking_status", "loc_info",
        "r4_ha_09", "r4_ha_10", "r4_ha_11", "donor_y3_hhid", "Latitude", "Longitude",
    ]].reset_index(drop=True)


def derive_point_carried_from_2012_13(upd_cover, w3_admitted, updated_ids, *, cover_2019=None):
    """Carry 2012-13 displaced points forward for verified ``same location`` Extended stayers.

    - ``cover_2019 is None``: 1-step carry-forward to ``2014-15`` Extended
      (``ha_07_1 == 1`` and ``ResidenceStatus == 'same location'``), linking via
      form-recorded ``ha_09`` (with the published W3 UPD correction applied).
    - ``cover_2019 is not None``: strict 2-step carry-forward to ``2019-20``
      (``ResidenceStatus == 'same location'`` in BOTH ``2014-15`` and ``2019-20``).
    """
    w3_spec = next(s for s in _SOURCES if s.round == 3 and s.plot_key is None)
    member = f"{w3_spec.catalog}/{w3_spec.member}"
    if cover_2019 is None:
        rec = _r4_extended_carried_records(upd_cover, w3_admitted, updated_ids)
        return _format_household_points(
            "2014-15", rec["r_hhid"].tolist(),
            rec["Latitude"].to_numpy(), rec["Longitude"].to_numpy(),
            member, offset_basis=None, derivation=CARRIED_FROM_2012_13,
        )
    rec = _2019_carried_records(upd_cover, w3_admitted, cover_2019, updated_ids)
    return _format_household_points(
        "2019-20", rec["sdd_hhid"].tolist(),
        rec["Latitude"].to_numpy(), rec["Longitude"].to_numpy(),
        member, offset_basis=None, derivation=CARRIED_FROM_2012_13,
    )


def _2020_carried_records(upd_cover, ea_offset, cover_2020, updated_ids):
    """Return 2020-21 Refresh verified same-location carry-forward table."""
    r4 = _dedup_upd_r4(upd_cover)
    r4_ref = build_r4_refresh_coordinates(upd_cover, ea_offset, updated_ids)
    c20 = _project(cover_2020, _COVER_2020_COLUMNS, _COVER_2020_NAME)
    bad = [hh for hh in c20["y5_hhid"] if not _text_key(hh)]
    if bad or c20["y5_hhid"].duplicated().any():
        raise ValueError("2020-21 cover contains blank, malformed, or duplicate y5_hhid")
    wave_map = _validated_wave_map(updated_ids, "2020-21")
    ambiguous = _ambiguous_keys(set(c20["y5_hhid"]), wave_map)
    if c20.empty or r4_ref.empty:
        return pd.DataFrame(columns=[
            "y5_hhid", "y4_hhid", "hh_a10", "tracking_class", "hh_tracking_status",
            "loc_info", "r4_clusterid", "Latitude", "Longitude",
        ])
    status = _residence.derive_residence_status(
        _residence._codes(c20, _residence.QUESTIONS["2020-21"]),
        _residence._ids(c20["y4_hhid"]),
        "2020-21",
    )
    same20 = c20[
        status["ResidenceStatus"].eq(_residence.SAME)
        & ~c20["y5_hhid"].isin(ambiguous)
    ].copy()
    same20["y4_hhid_clean"] = _residence._ids(same20["y4_hhid"])
    r4_pts = r4_ref.xs("2014-15", level="t")
    r4_pts = r4_pts[r4_pts["Latitude"].notna() & r4_pts["Longitude"].notna()]
    r4_cids = r4.set_index("r_hhid")["clusterid"].map(format_id)
    matched = same20[same20["y4_hhid_clean"].isin(r4_pts.index)].copy()
    if matched.empty:
        return pd.DataFrame(columns=[
            "y5_hhid", "y4_hhid", "hh_a10", "tracking_class", "hh_tracking_status",
            "loc_info", "r4_clusterid", "Latitude", "Longitude",
        ])
    donor_keys = matched["y4_hhid_clean"].tolist()
    matched["r4_clusterid"] = r4_cids.loc[donor_keys].to_numpy()
    matched["Latitude"] = r4_pts.loc[donor_keys, "Latitude"].to_numpy()
    matched["Longitude"] = r4_pts.loc[donor_keys, "Longitude"].to_numpy()
    return matched[[
        "y5_hhid", "y4_hhid", "hh_a10", "tracking_class", "hh_tracking_status",
        "loc_info", "r4_clusterid", "Latitude", "Longitude",
    ]].reset_index(drop=True)


def derive_point_carried_from_2014_15(upd_cover, ea_offset, cover_2020, updated_ids):
    """Carry 2014-15 Refresh EA-offset points forward for verified 2020-21 stayers.

    Links on the form's raw ``y4_hhid`` before the framework's ``id_walk``,
    recovering households whose panel ID followed a departing head into a split-off.
    """
    rec = _2020_carried_records(upd_cover, ea_offset, cover_2020, updated_ids)
    return _format_household_points(
        "2020-21", rec["y5_hhid"].tolist(),
        rec["Latitude"].to_numpy(), rec["Longitude"].to_numpy(),
        f"{R4_EA_OFFSET.catalog}/{R4_EA_OFFSET.member}",
        offset_basis=R4_EA_OFFSET.offset_basis,
        derivation=CARRIED_FROM_2014_15,
    )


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


def inputs_point_carried_from_2012_13(wave):
    """Return the exact cover linkage fields behind 2012-13 carry-forward rows at raw (t, i)."""
    from lsms_library.country import Country

    if wave not in ("2014-15", "2019-20"):
        raise ValueError(
            "point-carried-from-2012-13 applies to 2014-15 and 2019-20, not " + repr(wave)
        )
    country = Country("Tanzania", preload_panel_ids=False)
    w3_spec = next(s for s in _SOURCES if s.round == 3 and s.plot_key is None)
    cover = _read_selected(country[w3_spec.wave], _COVER_NAME, _COVER_R4_COLUMNS, _COVER_CHECKSUM)
    _, w3_result = read_and_bridge(country[w3_spec.wave], w3_spec, cover, country.updated_ids)
    member = f"{w3_spec.catalog}/{w3_spec.member}"
    if wave == "2014-15":
        rec = _r4_extended_carried_records(cover, w3_result, country.updated_ids)
        out = rec[["r_hhid", "ha_09", "ha_07_1", "ha_10", "ha_11", "donor_y3_hhid"]].copy()
        out["donor_member"] = member
        return out.assign(t="2014-15", i=rec["r_hhid"].tolist()).set_index(["t", "i"])
    c19 = _read_selected(country["2019-20"], _COVER_2019_NAME,
                         _COVER_2019_COLUMNS, _COVER_2019_CHECKSUM)
    rec = _2019_carried_records(cover, w3_result, c19, country.updated_ids)
    out = rec[[
        "sdd_hhid", "y4_hhid", "hh_a10", "hh_tracking_status", "loc_info",
        "r4_ha_09", "r4_ha_10", "r4_ha_11", "donor_y3_hhid",
    ]].copy()
    out["donor_member"] = member
    return out.assign(t="2019-20", i=rec["sdd_hhid"].tolist()).set_index(["t", "i"])


def inputs_point_carried_from_2014_15(wave="2020-21"):
    """Return the exact cover linkage fields behind 2014-15 Refresh carry-forward rows."""
    from lsms_library.country import Country

    if wave != "2020-21":
        raise ValueError(
            "point-carried-from-2014-15 applies to 2020-21 only, not " + repr(wave)
        )
    country = Country("Tanzania", preload_panel_ids=False)
    cover = _read_selected(country["2014-15"], _COVER_NAME, _COVER_R4_COLUMNS, _COVER_CHECKSUM)
    ea_offset = _read_selected(
        country["2014-15"],
        R4_EA_OFFSET.path.split("/Data/", 1)[1],
        R4_EA_OFFSET.columns,
        R4_EA_OFFSET.md5,
    )
    c20 = _read_selected(country["2020-21"], _COVER_2020_NAME,
                         _COVER_2020_COLUMNS, _COVER_2020_CHECKSUM)
    rec = _2020_carried_records(cover, ea_offset, c20, country.updated_ids)
    out = rec[[
        "y5_hhid", "y4_hhid", "hh_a10", "tracking_class",
        "hh_tracking_status", "loc_info", "r4_clusterid",
    ]].copy()
    out["donor_member"] = f"{R4_EA_OFFSET.catalog}/{R4_EA_OFFSET.member}"
    return out.assign(t="2020-21", i=rec["y5_hhid"].tolist()).set_index(["t", "i"])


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
    """Build the 2008-15 physical script output for household or plot geovariables.

    The scripts name their DVC dependencies literally for existing cache
    fingerprinting. Both declarations must agree with the sealed manifest
    before any IO. Only Country/Feature assembly walks IDs.
    """
    from lsms_library.country import Country

    if table not in _PUBLIC_FIELDS:
        raise ValueError("unregistered Tanzania geovariables table")
    plot = table == "plot_geovariables"
    sources = [spec for spec in _SOURCES if (spec.plot_key is not None) == plot]
    expected_members = tuple(s.path.split("/Data/", 1)[1] for s in sources)
    if not plot:
        expected_members = expected_members + (R4_EA_OFFSET.path.split("/Data/", 1)[1],)
    if tuple(data_members) != expected_members or cover_member != _COVER_NAME:
        raise ValueError(f"Tanzania/{table}: script sources do not match the sealed manifest")

    country = Country("Tanzania", preload_panel_ids=False)
    eligibility = tuple(country.resources.get("Logical Table Waves", {}).get(table, ()))
    expected_eligibility = tuple(s.wave for s in sources) if plot else HOUSEHOLD_WAVES
    if eligibility != expected_eligibility:
        raise ValueError(f"Tanzania/{table}: eligibility does not match the sealed manifest")

    cover_cols = ("round", "r_hhid") if plot else _COVER_R4_COLUMNS
    cover = _read_selected(country[sources[0].wave], cover_member,
                           cover_cols, _COVER_CHECKSUM)
    updated_ids = country.updated_ids
    if updated_ids is None:
        raise RuntimeError(f"Tanzania/{table}: missing committed household ID map")

    frames = []
    w3_result = None
    for spec in sources:
        native, result = read_and_bridge(country[spec.wave], spec, cover, updated_ids)
        _report_review(native, result)
        if not len(result.admitted):
            raise ValueError(f"{spec.wave}/{spec.member}: no admissible geovariables keys")
        if not plot and spec.round == 3:
            w3_result = result
        frames.append(_serving_fields(result, table))

    if not plot:
        ea_offset = _read_selected(
            country["2014-15"],
            R4_EA_OFFSET.path.split("/Data/", 1)[1],
            R4_EA_OFFSET.columns,
            R4_EA_OFFSET.md5,
        )
        r4_refresh = build_r4_refresh_coordinates(cover, ea_offset, updated_ids)
        r4_extended = derive_point_carried_from_2012_13(cover, w3_result, updated_ids)
        frames.extend([r4_refresh, r4_extended])
    return pd.concat(frames, verify_integrity=True)


def build_household_geovariables_2019(cover_member, upd_cover_member, w3_geo_member):
    """Build 2019-20 household_geovariables via 2-step same-location carry-forward."""
    from lsms_library.country import Country

    w3_spec = next(s for s in _SOURCES if s.round == 3 and s.plot_key is None)
    expected_w3 = f"../../2008-15/Data/{w3_spec.path.split('/Data/', 1)[1]}"
    if (cover_member != _COVER_2019_NAME
            or upd_cover_member != f"../../2008-15/Data/{_COVER_NAME}"
            or w3_geo_member != expected_w3):
        raise ValueError("Tanzania/household_geovariables (2019-20): script sources do not match manifest")

    country = Country("Tanzania", preload_panel_ids=False)
    eligibility = tuple(country.resources.get("Logical Table Waves", {}).get("household_geovariables", ()))
    if eligibility != HOUSEHOLD_WAVES:
        raise ValueError("Tanzania/household_geovariables: eligibility does not match manifest")
    updated_ids = country.updated_ids
    if updated_ids is None:
        raise RuntimeError("Tanzania/household_geovariables: missing committed household ID map")

    cover = _read_selected(country[w3_spec.wave], _COVER_NAME, _COVER_R4_COLUMNS, _COVER_CHECKSUM)
    _, w3_result = read_and_bridge(country[w3_spec.wave], w3_spec, cover, updated_ids)
    c19 = _read_selected(country["2019-20"], _COVER_2019_NAME,
                         _COVER_2019_COLUMNS, _COVER_2019_CHECKSUM)
    return derive_point_carried_from_2012_13(cover, w3_result, updated_ids, cover_2019=c19)


def build_household_geovariables_2020(cover_member, upd_cover_member, r4_offset_member):
    """Build 2020-21 household_geovariables via 2014-15 Refresh same-location carry-forward."""
    from lsms_library.country import Country

    expected_off = f"../../2008-15/Data/{R4_EA_OFFSET.path.split('/Data/', 1)[1]}"
    if (cover_member != _COVER_2020_NAME
            or upd_cover_member != f"../../2008-15/Data/{_COVER_NAME}"
            or r4_offset_member != expected_off):
        raise ValueError("Tanzania/household_geovariables (2020-21): script sources do not match manifest")

    country = Country("Tanzania", preload_panel_ids=False)
    eligibility = tuple(country.resources.get("Logical Table Waves", {}).get("household_geovariables", ()))
    if eligibility != HOUSEHOLD_WAVES:
        raise ValueError("Tanzania/household_geovariables: eligibility does not match manifest")
    updated_ids = country.updated_ids
    if updated_ids is None:
        raise RuntimeError("Tanzania/household_geovariables: missing committed household ID map")

    cover = _read_selected(country["2014-15"], _COVER_NAME, _COVER_R4_COLUMNS, _COVER_CHECKSUM)
    ea_offset = _read_selected(
        country["2014-15"],
        R4_EA_OFFSET.path.split("/Data/", 1)[1],
        R4_EA_OFFSET.columns,
        R4_EA_OFFSET.md5,
    )
    c20 = _read_selected(country["2020-21"], _COVER_2020_NAME,
                         _COVER_2020_COLUMNS, _COVER_2020_CHECKSUM)
    return derive_point_carried_from_2014_15(cover, ea_offset, c20, updated_ids)
