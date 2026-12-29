"""NPS cover evidence for the opt-in location lookup (GH #2622)."""
import pandas as pd

from lsms_library.countries.Tanzania._ import tanzania_residence as residence
from lsms_library.country import most_complete_row
from lsms_library.derivations import resolve_callable
from lsms_library.local_tools import df_from_orgfile, format_id, get_dataframe, id_walk


_UPD = {"2008-09": 1, "2010-11": 2, "2012-13": 3, "2014-15": 4}
_FROM_CODE = "Tanzania::cluster_features::upd-district-name-from-round-3"
_FROM_ID = "Tanzania::cluster_features::upd-district-name-from-id-digit"
_CODES = ["RegionCode", "DistrictCode"]
_TEXT = ["Region", "District", "ReportedRegion", "ReportedDistrict",
         "SourceRegion", "SourceDistrict"]
_FLAGS = ["Preloaded", "AddressWithheld", "DistrictFromCode", "DistrictFromClusterId",
          "CodeNotTrusted", "CodesDisagree"]
_DTYPES = {**dict.fromkeys(_TEXT, "string"), **dict.fromkeys(_CODES, "Int64"),
           **dict.fromkeys(_FLAGS, bool)}


def _read_cover(path, keys):
    """Bind the Stata value labels to the same rows as the untouched numbers."""
    raw = get_dataframe(path, convert_categoricals=False, missing_codes=False)
    labels = get_dataframe(path)
    if not raw[keys].equals(labels[keys]):
        raise ValueError("Tanzania labelled and numeric covers disagree")
    return raw, labels


def _district_names(country):
    path = country.file_path / "2008-15" / "_" / "categorical_mapping.org"
    return df_from_orgfile(path, name="upd_district_code").set_index("Code")["District"]


def _answers(raw, labels, wave, sampled):
    """Select both answers from the same source. Withhold the entire old address."""
    out = pd.DataFrame(False, index=raw.index, columns=_FLAGS)
    fields = ("ha_01_1", "ha_02_1") if wave in _UPD else ("hh_a01_1", "hh_a02_1")
    names = ("ha_01_1", "ha_02_2") if wave in _UPD else fields
    if not sampled and wave not in _UPD:
        answers = residence._codes(raw, residence.QUESTIONS[wave])
        out["AddressWithheld"] = residence.derive_old_address_only(answers)
    if wave == "2019-20":
        previous = ("t0_region", "t0_district")
        if sampled:
            out["Preloaded"] = True
            names = fields = previous
        else:
            places = {k: labels[k] for k in (*fields, *previous)}
            current, preloaded = residence.derive_current_address(raw.assign(**places))
            out["Preloaded"] = preloaded

    for place, field, name in zip(("Region", "District"), fields, names):
        code = raw[field]
        label = residence._text(labels[name])
        source = pd.Series(field, index=raw.index, dtype="string")
        if wave == "2019-20" and not sampled:
            earlier = "t0_" + place.lower()
            code = code.mask(out.Preloaded, raw[earlier])
            source = source.mask(out.Preloaded, earlier)
            label = current[place]
        out[place + "Code"] = code.mask(out.AddressWithheld)
        out["Reported" + place] = label.mask(out.AddressWithheld)
        out["Source" + place] = source.mask(out.AddressWithheld)
        # The Y5 builders capitalize labels before the ordinary spelling table.
        value = out["Reported" + place]
        out[place] = value.str.upper() if wave == "2020-21" else value
    return out


def _sampled(country, wave, raw, labels, hh, cluster):
    # Work on exactly the candidates and their order at the #837 projection.
    # A code, a dictionary hit or a provenance flag must never break a tie.
    covers = country[wave].grab_data("cluster_features").reorder_levels(["t", "i", "v"])
    if not covers.index.is_unique:
        raise ValueError("Tanzania cluster candidates have repeated keys")
    chosen = most_complete_row(covers.assign(_position=range(len(covers))), ["t", "v"],
                               exclude={"Derivation", "_position"})

    reports = _answers(raw, labels, wave, sampled=True)
    reports.index = pd.MultiIndex.from_arrays(
        [raw[hh].map(format_id), raw[cluster].map(format_id)], names=["i", "v"])
    if wave in _UPD:
        # Panel descendants repeat earlier covers. An interview can also
        # appear under more than one cluster. Keep the full within-round key.
        repeated = reports.groupby(level=["i", "v"], dropna=False)
        if repeated.nunique(dropna=False).gt(1).any(axis=None):
            raise ValueError("Tanzania UPD locations disagree across repeated lines")
        reports = reports[~reports.index.duplicated()]
    if not reports.index.is_unique:
        raise ValueError("Tanzania cover key is ambiguous")
    positions = reports.index.get_indexer(covers.index.droplevel("t"))
    if (positions < 0).any():
        raise ValueError("Tanzania cluster candidates do not match the cover")
    aligned = reports.take(positions).set_axis(covers.index)
    out = aligned.take(chosen._position.to_numpy()).set_axis(chosen.index)
    by_cluster = aligned[_CODES].groupby(level=["t", "v"])
    out["CodesDisagree"] = by_cluster.nunique(dropna=False).gt(1).any(axis=1)
    if wave in ("2008-09", "2010-11"):
        # Replay #1441 for the name only, before any council synonyms.
        # Neither derivation supplies or replaces an observed code.
        rules = country.derivations("cluster_features")
        names = _district_names(country)
        named = out[["Region", "District"]].assign(_district_code=out.DistrictCode)
        for key in (_FROM_CODE, _FROM_ID):
            named = resolve_callable(rules[key]["function"])(named, codes=names)
        out["District"] = named.District
        for key, flag in [(_FROM_CODE, "DistrictFromCode"), (_FROM_ID, "DistrictFromClusterId")]:
            out[flag] = named.Derivation.eq(key).fillna(False)
            if not out[flag].eq(chosen.Derivation.str.contains(key, regex=False, na=False)).all():
                raise ValueError("Tanzania sampled district evidence disagrees with the projection")
        # #1441 has two exceptions with a name and one without one.
        out["CodeNotTrusted"] = out.DistrictFromClusterId | out.District.isna()
    return out


def _current(country, wave, raw, labels, hh):
    if wave in _UPD:
        raw = residence._upd_households(raw)
        labels = labels.loc[raw.index]
    out = _answers(raw, labels, wave, sampled=False)
    if wave == "2010-11":
        out["District"] = residence.derive_district_name(
            raw.ha_01_1, raw.ha_02_1, raw.clusterid, _district_names(country))
        out["DistrictFromCode"] = out.District.notna()
        out["CodeNotTrusted"] = raw.clusterid.map(format_id).isin(residence.CODE_NOT_TRUSTED)
    return out.assign(t=wave, i=residence._ids(raw[hh])).set_index(["t", "i"])


def location_inputs(country, table, served):
    """Return location evidence on exactly the supplied Tanzania Country index.

    Pass ``cluster_features`` or ``household_residence`` and its served frame.
    Only the index identifies the requested rows. Region and District are
    the #2605 names before council synonyms. ReportedRegion and ReportedDistrict
    are the decoded answers before spelling changes or derived names. UPD has
    no written district in its first two rounds. Its name field is ha_02_2.
    SourceRegion and SourceDistrict identify the *numeric* survey fields.

    Preloaded means the SDD t0 fields supplied the pair. These describe the
    earlier frame address for every sampled cluster and the current address
    only for a verified stayer. The old-address rule withholds the entire
    location. CodesDisagree compares raw pairs on the retained cluster
    candidates and is always false for a current address. CodeNotTrusted
    marks #1441's three exceptional clusters or #2290's explicitly rejected
    household codes. A missing name alone on a residence does not set it.
    """
    key = {"cluster_features": "v", "household_residence": "i"}.get(table)
    if country.name != "Tanzania" or key is None:
        raise ValueError("Expected Tanzania cluster_features or household_residence")
    index = served.index
    if (not isinstance(index, pd.MultiIndex) or index.nlevels != 2
            or set(index.names) != {"t", key} or not index.is_unique):
        raise ValueError("Expected the unique Country index for the requested location")
    if len(index) == 0:
        return pd.DataFrame(index=index, columns=list(_DTYPES)).astype(_DTYPES)

    sampled = table == "cluster_features"
    pieces = []
    sources = {}
    for wave in index.unique("t"):
        if wave not in residence.COVERS and not (sampled and wave == "2008-09"):
            raise ValueError("Unsupported Tanzania wave for the requested location")
        hh = residence.HHID.get(wave, "r_hhid")
        cluster = "y5_cluster" if wave == "2020-21" else "clusterid"
        path = country.file_path / residence.COVERS.get(wave, residence.UPD)
        if path not in sources:
            keys = [hh, cluster] + (["round"] if wave in _UPD else [])
            sources[path] = _read_cover(path, keys)
        raw, labels = sources[path]
        if wave in _UPD:
            raw = raw[raw["round"].eq(_UPD[wave])]
            labels = labels.loc[raw.index]
        if sampled:
            pieces.append(_sampled(country, wave, raw, labels, hh, cluster))
        else:
            pieces.append(_current(country, wave, raw, labels, hh))

    out = pd.concat(pieces)
    if not sampled and country.updated_ids is not None:
        out = id_walk(out, country.updated_ids, state="raw")
    out = out.reorder_levels(index.names)
    if not out.index.is_unique or not index.isin(out.index).all():
        raise ValueError("Tanzania locations do not match the requested index")
    out = out.reindex(index)
    for col in ("Region", "District"):
        out[col] = residence._place_label(out[col].astype("string"), col)
    return out[list(_DTYPES)].astype(_DTYPES)
