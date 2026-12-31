"""Aggregate checks on the India 1997–98 release (GH #2045).

With the authorized files available, run from the checkout root:

    PYTHONPATH=. python -c 'from lsms_library._india_village_identity_audit import audit; print(len(audit()["sources"]))'

Expect 52. Only the audit reads the producer note. No proposed assignment
feeds a loader. See India's CONTENTS.org and .coder/ledger/2045-*.md.
"""

from itertools import permutations
import re
import warnings

import numpy as np
import pandas as pd

from .country import Country, _normalise_sample_weights
from .data_access import get_data_file
from .diagnostics import load_feature
from .local_tools import get_dataframe


def _key(frame, column, counts, *, mover=False):
    """Parse integral identifiers before format_id could discard a fraction."""
    if column not in frame:
        counts[column + "_absent"] = True
        return pd.Series(pd.NA, index=frame.index, dtype="Int64")
    text = frame[column].astype("string").str.strip().replace("", pd.NA)
    counts[column + "_empty"] = int(text.isna().sum())
    if mover:
        counts["mover"] = int(text.eq("Mover").sum())
        text = text.replace("Mover", pd.NA)
    digits = text.str.extract(r"^([0-9]+)(?:\.0+)?$", expand=False)
    counts[column + "_invalid"] = int((text.notna() & digits.isna()).sum())
    return digits.astype("Int64")


def _coverage(v, frame):
    """Coverage of valid distinct keys. Blank and malformed rows count separately."""
    keys = set(v.dropna())
    return dict(rows=len(v), villages=len(keys), missing=len(frame - keys),
                extra=len(keys - frame), repeated=int(v[v.duplicated()].nunique()),
                excess=int(v.count()) - len(keys))


def _households(i, v, listed, reserves, number=None):
    """Count joins to HHLIST. Repeated people or activities can share one village."""
    duplicates = listed.index[listed.index.duplicated(keep=False)]
    unique = listed.loc[listed.index.notna() & ~listed.index.isin(duplicates)]
    expected = i.map(unique.village)
    orphan = i.notna() & ~i.isin(listed.index)
    conflicts = expected.notna() & v.notna() & v.ne(expected)
    counts = dict(
        households=i.nunique(), missing_households=len(set(listed.index) - set(i.dropna())),
        orphans=i[orphan].nunique(), orphan_rows=int(orphan.sum()),
        orphan_reserve_rows=int((orphan & v.isin(reserves)).sum()),
        ambiguous=i[i.isin(duplicates)].nunique(),
        conflicting=i[conflicts].nunique(),
        unverified=i[i.isin(unique.index) & (expected.isna() | v.isna())].nunique(),
        multiple_villages=int(v.groupby(i).nunique().gt(1).sum()),
    )
    if number is not None:
        complete = i.notna() & v.notna() & number.notna()
        counts["incomplete"] = int((~complete).sum())
        counts["arithmetic_errors"] = int((i.ne(100 * v + number) & complete).sum())
        counts["exact_reserves"] = int(sum(
            bool((unique.village == r).any())
            and not (listed.village.eq(r) & listed.index.isin(duplicates)).any()
            and i[v == r].notna().all()
            and set(i[v == r]) == set(listed.index[listed.village == r])
            for r in reserves
        ))
    return counts


def _lists(psu, hh, reserves):
    """Check design fields before any normalization of sample weights."""
    unique = psu.loc[~psu.village.duplicated(keep=False)].dropna(subset=["village"])
    ref = unique.set_index("village")
    linked = hh.village.isin(ref.index)
    result = dict(
        multiply_matched=hh.village[hh.village.isin(psu.village) & ~linked].nunique(),
        orphan_villages=hh.village[~hh.village.isin(psu.village)].nunique(),
        matched_rows=int(linked.sum()),
        duplicate_households=hh.hhcode[hh.hhcode.duplicated()].nunique(),
        duplicate_slots=int(hh.duplicated(["village", "hh"]).sum()),
    )
    for field in ("state", "district", "stratum", "weight", "vname",
                  "state_label", "district_label", "stratum_label"):
        left = hh.loc[linked, field]
        right = hh.loc[linked, "village"].map(ref[field])
        valid = left.notna() & right.notna()
        if field == "vname" or field.endswith("_label"):
            valid &= left.astype("string").str.strip().ne("")
            valid &= right.astype("string").str.strip().ne("")
        result[field] = dict(missing=int((~valid).sum()),
                             different=int((valid & left.ne(right)).sum()))

    districts = psu.loc[psu.village.isin(reserves), "district"]
    area = psu.loc[psu.district.isin(districts)]
    result.update(
        reserve_districts=districts.nunique(),
        reserve_stratum_rows=int((psu.village.isin(reserves) & psu.stratum.eq(3)).sum()),
        invalid_weights=sum(int((x.weight.isna() | ~np.isfinite(x.weight) | x.weight.le(0)).sum())
                            for x in (psu, hh)),
        uniform_district_weights=bool(len(area) and area.district.notna().all()
                                      and area.weight.notna().all() and area.weight.gt(0).all()
                                      and area.groupby("district").weight.nunique().eq(1).all()),
    )
    return result


def _labels(psu, cover, reserves):
    """Use singleton village keys only. Count label ambiguities on the full inputs."""
    result = {}
    for left, right in (("vname", "q1a03"), ("state_label", "q1a01"),
                        ("district_label", "q1a02")):
        pairs = []
        for data, column in ((psu, left), (cover, right)):
            label = data[column].astype("string").str.strip().str.casefold().replace("", pd.NA)
            pairs.append(pd.DataFrame({"v": data.village, "label": label}))
        a, b = pairs
        joint = pd.concat(pairs, ignore_index=True)
        x, y = [p.loc[p.v.notna() & ~p.v.duplicated(keep=False)].set_index("v").label
                for p in pairs]
        links = pd.concat([x.rename("a"), y.rename("b")], axis=1).dropna()
        equal = links.a.eq(links.b)
        result[left] = dict(
            compared=len(links), same=int(equal.sum()),
            same_reserves=int(equal[equal.index.isin(reserves)].sum()),
            distinct_left=a.label.nunique(), distinct_right=b.label.nunique(),
            associations=len(links.drop_duplicates()),
            missing_labels=int(joint.label.isna().sum()),
            conflicting_keys=sum(int(p.groupby("v").label.nunique().gt(1).sum()) for p in pairs),
        )
        if left == "vname":
            result[left].update(
                shared_names=int(joint.groupby("label").v.nunique().gt(1).sum()),
                prefixes=sum(s != t and (s.startswith(t) or t.startswith(s))
                             for s, t in links.itertuples(index=False, name=None)),
            )
    return result


def _assignments(primary, sampled, blocks, modules, note):
    """Enumerate candidate assignments. A collision uses two distinct source keys.

    Treat contiguous district blocks and full distinct coverage as hypotheses.
    Only an assignment unique under both can support the conditional counts.
    """
    absent, reserves = primary - sampled, sampled - primary
    result = dict(unlisted_slots=len(absent), reserves=len(reserves),
                  observed_slots=len(absent & set().union(*modules.values())),
                  candidates=0, within_district=0, compatible=0)
    # Bound enumeration to this release and require a complete partition.
    if (not absent or len(absent) != len(reserves) or len(absent) > 3
            or not result["observed_slots"]
            or set().union(*(b for b, _ in blocks)) != primary
            or set().union(*(g for _, g in blocks)) != sampled
            or sum(len(b) for b, _ in blocks) != len(primary)):
        return result
    eligible = []
    for targets in permutations(reserves):
        assignment = dict(zip(absent, targets))
        result["candidates"] += 1
        if not all({assignment.get(k, k) for k in block} == actual
                   for block, actual in blocks):
            continue
        result["within_district"] += 1
        collisions = {name: sum(a in keys and b in keys for a, b in assignment.items())
                      for name, keys in modules.items()}
        eligible.append((assignment, collisions))

    valid = [a for a, collisions in eligible if not any(collisions.values())]
    result["compatible"] = len(valid)
    result["collisions"] = {name: sum(c[name] for _, c in eligible)
                            for name in modules}
    result["options"] = {
        name: len({frozenset((k, a[k]) for k in keys & absent) for a, c in eligible
                   if not c[name]}) for name, keys in modules.items() if keys & absent
    }
    # The recommendation writes both numbers as plurals. Other numerals
    # elsewhere in the note cannot identify the direction of this clause.
    clauses = re.findall(r"\bto\s+recode\s+(?:the\s+)?([0-9]+)s\s+to\s+([0-9]+)s\b",
                         note, flags=re.IGNORECASE)
    result["clauses"] = len(clauses)
    if len(clauses) == 1:
        old, new = map(int, clauses[0])
        result["same_direction"] = sum(int(a.get(old) == new) for a, _ in eligible)
    if len(valid) == 1:
        assignment, = valid
        projected = [{assignment.get(k, k) for k in keys}
                     for keys in modules.values() if keys & absent]
        result["full_after"] = sum(keys == sampled for keys in projected)
        result["subset_after"] = sum(keys < sampled for keys in projected)
        if len(clauses) == 1:
            result["direction_agrees"] = bool(assignment.get(old) == new)
            if result["direction_agrees"]:
                result.update(
                    note_modules=sum(old in keys for keys in modules.values()),
                    note_district_reserves=sum(
                        len(actual & reserves) for block, actual in blocks if old in block
                    ),
                    other_modules=sum(bool((absent - {old}) & keys) for keys in modules.values()),
                    both=sum(old in keys and bool((absent - {old}) & keys)
                             for keys in modules.values()),
                )
    return result


def _calculate():
    country = Country("India")
    wave = country["1997-98"]
    folder = wave.file_path / "Data"
    sources, modules = {}, {}
    native_links, served_orphans = set(), set()

    def source(name):
        path = folder / (name + ".DTA")
        raw, labels = (get_dataframe(path, convert_categoricals=decode, missing_codes=False)
                       for decode in (False, True))
        key = ("distcode" if name in {"SECT06A", "SECT09B3"} else
               "vcode" if "vcode" in raw else "village")
        columns = [key] + (["hhcode", "hh"] if name.startswith(("HH", "SECT")) else [])
        report = sources[name] = {}
        report["key_reads_agree"] = (all(c in raw and c in labels for c in columns)
                                     and raw[columns].equals(labels[columns]))
        v = _key(raw.rename(columns={key: "village"}), "village", report)
        if name.startswith("VILL"):
            payload = raw.drop(columns=[key], errors="ignore").loc[v.isna()]
            payload = payload.replace(r"^\s*$", pd.NA, regex=True)
            report["unkeyed_populated"] = int(payload.notna().any(axis=1).sum())
        if name in {"HHLIST", "PSULIST"}:
            for field in ("state", "district", "stratum"):
                raw[field + "_label"] = labels[field]
        return raw.assign(village=v)

    psu, hh = source("PSULIST"), source("HHLIST")
    frame = set(psu.village.dropna())
    design_size = 120  # India CONTENTS.org, sampling strategy
    primary = set(range(1, design_size + 1))
    reserves = frame - primary
    hh["hhcode"] = _key(hh, "hhcode", sources["HHLIST"])
    listed = hh.set_index("hhcode")
    lists = _lists(psu, hh, reserves)
    for name, data in (("PSULIST", psu), ("HHLIST", hh)):
        sources[name].update(_coverage(data.village, frame))
    sources["HHLIST"].update(_households(hh.hhcode, hh.village, listed, reserves,
                                         _key(hh, "hh", sources["HHLIST"])))

    for sidecar in sorted(folder.glob("*.DTA.dvc")):
        name = sidecar.name.removesuffix(".DTA.dvc")
        if name in {"PSULIST", "HHLIST"}:
            continue
        data = source(name)
        report = sources[name]
        report.update(_coverage(data.village, frame))
        report["reserves"] = len(set(data.village.dropna()) & reserves)
        if name.startswith("SECT"):
            i = _key(data, "hhcode", report)
            report.update(_households(i, data.village, listed, reserves, _key(data, "hh", report)))
            native_links.update(zip(i, data.village))
            if name == "SECT01A":
                education = data[["hhcode", "idcode", "village"]]
        elif name.startswith("VILL"):
            modules[name] = set(data.village.dropna())
            report["outside_both"] = len(modules[name] - primary - frame)
            if name == "VILL01A1":
                labels = _labels(psu, data, reserves)
        else:
            raise ValueError("Unclassified India source")

    # Check whether consecutive blocks of the observed district sizes
    # can accommodate the listed primary slots. Do not pair by sorting.
    groups = [set(s) for _, s in psu.groupby(["state", "district", "stratum"]).village]
    blocks, start = [], 1
    for group in sorted(groups, key=lambda g: min(g & primary, default=design_size + 1)):
        blocks.append((set(range(start, start + len(group))), group))
        start += len(group)
    note_path = get_data_file("India/1997-98/Data/Read_Village_Files.TXT")
    alternatives = _assignments(primary, frame, blocks, modules, note_path.read_text(encoding="latin-1"))

    served = {}
    sample = country.sample().reset_index()
    sample_ids = _key(sample, "i", {})
    sample_v = _key(sample, "v", {})
    unique = sample_ids.notna() & ~sample_ids.duplicated(keep=False)
    lookup = sample_v[unique].set_axis(sample_ids[unique])
    if listed.index.is_unique and unique.all() and set(sample_ids) == set(listed.index):
        expected = _normalise_sample_weights(listed[["weight"]].copy()).weight
        strata = listed.stratum_label.astype("string").str.strip()
        matches = sample.strata.eq(sample_ids.map(strata))
        lists["sample_strata_agree"] = bool(matches.fillna(False).all())
        lists["sample_weights_agree"] = all(
            np.allclose(sample[col].astype(float), sample_ids.map(expected), rtol=1e-7, atol=0)
            for col in ("weight", "panel_weight")
        )
    for name in country.data_scheme:
        data = sample if name == "sample" else load_feature(country, name).reset_index()
        if name == "cluster_features":
            lists["text_overlap"] = len(set(sample.v.dropna()) & set(data.v.dropna()))
            lists["suffix_only"] = {str(k) + ".0" for k in data.v} == set(sample.v)
        report = served[name] = dict(explicit="v" in data)
        if name == "assets" and "v" not in data:
            data = data.assign(v=_key(data, "i", {}).map(lookup))
        derived = name == "household_characteristics"
        v = _key(data, "v", report, mover=derived)
        report.update(_coverage(v, frame))
        if name != "cluster_features":
            i = _key(data, "i", report)
            report.update(_households(i, v, listed, reserves))
            served_orphans.update(set(i.dropna()) - set(listed.index))
            if derived:
                report["mover_listed"] = int(i[data.v.eq("Mover")].isin(listed.index).sum())

    direct = wave.individual_education().reset_index()
    wave_education = {}
    wave_keys = pd.DataFrame({src: _key(direct, key, wave_education)
                              for src, key in zip(education.columns, ("i", "pid", "v"))})
    wave_education.update(_households(wave_keys.hhcode, wave_keys.village, listed, reserves))
    wave_education["complete"] = bool(
        not education.isna().any().any() and not wave_keys.isna().any().any()
        and not education.duplicated().any() and not wave_keys.duplicated().any()
        and len(education) == len(wave_keys) == len(education.merge(wave_keys))
    )
    native_orphans = {i for i, v in native_links if pd.notna(i)} - set(listed.index)
    complete_links = [(i, v) for i, v in native_links if pd.notna(i) and pd.notna(v)]
    return dict(sources=sources, lists=lists, labels=labels, alternatives=alternatives,
                served=served, wave_education=wave_education,
                additional_section_links=len(complete_links) - len({i for i, _ in complete_links}),
                native_orphans=len(native_orphans), served_orphans=len(served_orphans),
                shared_orphans=len(native_orphans & served_orphans))


def audit():
    """Report counts only. Keep the original exception and its locals private."""
    try:
        with warnings.catch_warnings(record=True):
            return _calculate()
    except Exception:
        # Raise outside the handler to avoid retaining a potentially
        # sensitive reader exception, including through __context__.
        pass
    raise RuntimeError("India village audit failed. Check the release and source access.")
