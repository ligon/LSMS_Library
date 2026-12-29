"""Survey-specific lookups for working with administrative boundaries."""

import pandas as pd

from .local_tools import all_dfs_from_orgfile


_NPS_PERIODS = {
    "2008-09": "Early", "2010-11": "Early", "2012-13": "Early",
    "2014-15": "Refresh", "2019-20": "Late", "2020-21": "Late",
}
_AREA_KEYS = ["Period", "RegionCode", "DistrictCode", "Region", "District"]
_REF = ["adm1_srcid", "adm1_pcode", "adm1_name", "adm2_srcid", "adm2_pcode", "adm2_name"]


def _tanzania_tables(path):
    tables = all_dfs_from_orgfile(path, to_numeric=False)
    reference = tables["cod_ab_2018"][_REF].astype("string")
    parents = reference[_REF[:3]].drop_duplicates()
    if (len(parents) != 31 or len(reference) != 170
            or reference.isna().any(axis=None) or reference.eq("").any(axis=None)
            or not all(parents[k].is_unique for k in _REF[:2])
            or not all(reference[k].is_unique for k in _REF[3:5])):
        raise ValueError("Expected the 31 regions and 170 unique districts of Tanzania COD-AB v01")

    rules = tables["survey_districts"].melt(
        id_vars=["RegionCode", "Region", "District", "adm2_srcid", "Basis", "Boundary"],
        value_vars=["Early", "Refresh", "Late"], var_name="Period", value_name="DistrictCode")
    rules = rules[rules.DistrictCode.ne("-")].copy()
    missing = rules.adm2_srcid.eq("-")
    if (not missing.eq(rules.Basis.eq("ambiguous predecessor")).all()
            or not rules.loc[~missing, "adm2_srcid"].isin(reference.adm2_srcid).all()):
        raise ValueError("Survey crosswalk has an invalid administrative reference")
    codes = {"RegionCode": "Int64", "DistrictCode": "Int64"}
    rules = rules.astype(codes).replace({"adm2_srcid": {"-": pd.NA}, "Boundary": {"-": pd.NA}})
    links = rules.set_index(_AREA_KEYS, verify_integrity=True)
    unsupported = tables["unlinked_late"].astype(codes).set_index(list(codes), verify_integrity=True)
    if not links.xs("Late").index.droplevel(["Region", "District"]).intersection(
            unsupported.index).empty:
        raise ValueError("Late survey district is both linked and excluded")
    return reference.set_index("adm2_srcid"), links, unsupported.Reason


def _link_tanzania(info, path):
    reference, links, unsupported = _tanzania_tables(path)
    period = pd.Series(info.index.get_level_values("t").map(_NPS_PERIODS), index=info.index)
    if period.isna().any():
        raise ValueError("No administrative comparison for the requested Tanzania wave")
    keys = pd.MultiIndex.from_frame(info.assign(Period=period)[_AREA_KEYS])
    match = links.reindex(keys).set_axis(info.index)
    codes = pd.MultiIndex.from_frame(info[["RegionCode", "DistrictCode"]])
    refusal = unsupported.reindex(codes).set_axis(info.index)

    status = pd.Series("unverified code or name", index=info.index, dtype="string")
    status.loc[match.adm2_srcid.notna()] = "candidate"
    status.loc[match.Basis.eq("ambiguous predecessor")] = "ambiguous predecessor"
    late = period.eq("Late") & refusal.notna()
    status.loc[late] = refusal.loc[late]
    # As for the names, use only the selected cover. CodesDisagree is a
    # separate flag so callers can exclude all competing cluster answers.
    status.loc[info[["District", "Region"]].isna().any(axis=1)] = "missing name"
    status.loc[info[["DistrictCode", "RegionCode"]].isna().any(axis=1)] = "missing code"
    status.loc[info.CodeNotTrusted] = "untrusted code"
    status.loc[info.AddressWithheld] = "old address withheld"
    linked = status.eq("candidate")
    result = info.assign(
        MapStatus=status,
        MapBasis=match.Basis.where(linked).astype("string"),
        BoundaryNote=match.Boundary.where(linked).astype("string"),
        adm2_srcid=match.adm2_srcid.where(linked).astype("string"),
    )
    # The map region is the parent of the candidate district. Historical
    # survey geography is retained even when those two regions differ.
    return result.join(reference, on="adm2_srcid", validate="many_to_one")


def tanzania_admin_lookup(country, table, *, waves=None):
    """Return native Tanzania NPS codes and candidate 2018 administrative links.

    Supply a Tanzania Country and choose ``"cluster_features"`` for the sampled
    place or ``"household_residence"`` for the interview address. Pass the
    same optional list of waves as for the Country call. The returned
    index matches that call. There are no first-round residence records.

    ``RegionCode`` and ``DistrictCode`` are reported survey numbers, local
    to the wave. ``Region`` and ``District`` are the displayed names for the
    selected table. ``ReportedRegion`` and ``ReportedDistrict`` give the
    source labels, where available. The first two surveys lack written
    district names. ``BaseDistrict`` precedes the council aliases.

    ``CodesDisagree`` flags clusters with multiple pairs among their covers.
    A link there describes only the selected cover. Drop flagged links
    when all covers must agree. ``MapStatus`` gives "candidate" or a reason
    the row has no link.
    Both ``adm2_srcid`` and ``adm2_pcode`` identify a candidate district in
    the 19 October 2018 NBS/OCHA COD-AB reference. Use its own parent
    (``adm1_*``) for that map. Inspect ``MapBasis`` and ``BoundaryNote``.
    A name link does not imply identical boundaries or place a household
    inside a polygon. No geocoding or network request to a map service
    is performed.
    """
    from .countries.Tanzania._.tanzania_councils import upd_council_names
    from .countries.Tanzania._.tanzania_location_inputs import location_inputs

    prefixes = {"cluster_features": "", "household_residence": "Residence"}
    if (getattr(country, "name", None) != "Tanzania"
            or not isinstance(table, str) or table not in prefixes):
        raise ValueError("Expected Tanzania cluster_features or household_residence")
    served = getattr(country, table)(waves=waves)
    info = location_inputs(country, table, served)
    prefix = prefixes[table]
    info["BaseDistrict"] = info.District
    if len(served):
        info["District"] = upd_council_names(
            info.index.get_level_values("t"), info.Region, info.DistrictCode, info.BaseDistrict)
        for place in ("Region", "District"):
            if not info[place].equals(served[prefix + place].astype("string")):
                raise ValueError(f"Selected Tanzania {place} does not agree with the cover")
    result = _link_tanzania(info, country.file_path / "_/administrative_links.org")
    result.attrs.update(
        table=table, reference="Tanzania NBS / UN OCHA ROSA COD-AB v01",
        reference_date="2018-10-19", reference_url="https://data.humdata.org/dataset/cod-ab-tza",
    )
    return result
