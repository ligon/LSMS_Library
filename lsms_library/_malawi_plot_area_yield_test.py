"""Can same-crop yields choose between readings of Malawi's code 2 / code 3 plot areas? (GH #1977)

A MEASUREMENT, requested by AgWelfare on GH #1977 (comment of 2026-12-31) as an
extension of the pre-ruling audit in ``_malawi_plot_area_unit_audit``.  Nothing
served changes: this module is imported by no builder, so it is in no build
fingerprint and moves no cache hash.  It also holds the GPS-only "is the code 3
answer a linear distance?" analysis the maintainer added on 2027-01-01.

Every choice below was fixed and committed BEFORE the rule was scored on held
data (the freeze commit is the one that adds this file).

PRE-REGISTERED by the scrum master before any measurement (verbatim)
--------------------------------------------------------------------
- Decisive margin: the runner-up candidate's summed squared standardized
  distance exceeds the best candidate's by at least 2.0.
- Reference cells: crop × wave × region on GPS-measured code 1 plots, excluding
  the plot's own household and own enumeration area; median and robust scale
  (1.4826 × MAD of log yield); a cell with fewer than 30 plots widens to
  crop × wave, then crop; below 30 at crop level the crop is not used for that
  plot; a plot with no usable crop gets no choice.
- Adoption bar, code 2 (hectares vs acres): among decisive choices accuracy
  ≥ 85% with the Wilson 95% lower bound ≥ 80%; share decisive ≥ 50%; AND the
  rule's share within a factor of two of GPS (over all code 2 test plots,
  non-decisive plots falling back to "as labelled") exceeds the best of the
  four baselines by ≥ 5 percentage points.
- Adoption bar, code 3: among plots where some candidate lies within a factor
  of two of GPS, decisive accuracy ≥ 85% (Wilson lower ≥ 80%) and share
  decisive ≥ 50%; AND overall share within a factor of two ≥ 60%.
- The rule must meet its bar in the pooled sample AND not fall below 70%
  decisive accuracy in any wave-component with ≥ 30 decisive plots.
- Sensitivity (reported, not part of the bar): restricted to directly reported
  kilograms.

Choices the request and the pre-registration leave open (fixed here, same commit)
--------------------------------------------------------------------------------
Sample and kilograms
  * Plots are the served-owned Module C rows of the audit loader (refresh copies
    excluded), keyed to the served ``(t, i, plot_id)`` through
    ``Country.updated_ids``.  A TEST plot has unit code 2 or 3, a positive
    estimate, a positive usable GPS area and a positive harvest in kilograms on
    at least one crop.
  * Kilograms are ``transformations.harvest_kg(Country('Malawi').crop_production())``
    per ``(t, i, plot_id, crop)``: the kilograms of the default
    ``yield_kg(on='plot')`` the request names (their sum over a plot's crops,
    over ``Area``, IS that yield).  ``Farm-level`` and ``unknown_plot`` rows name
    no plot and are out.  On Malawi the default ladder converts ``Kilogramme``,
    ``50 kg Bag`` and ``90 kg Bag`` (and the 319 rows with a ``Quantity_kg``);
    pails, ox-carts, baskets and the rest contribute nothing, so a plot-crop's
    kilograms can be incomplete.  A second arm with the shipped IHS5 factors
    (``malawi.crop_conversion_factors``) is a labelled SIDE RESULT, not the test.
  * A plot-crop's yield is its kilograms over the WHOLE plot's area (no
    intercropping share exists to divide by).
Reference
  * Reference plot-crops: unit code 1, GPS > 0 (and <= 2,500 acres), kilograms
    > 0; log(kg / GPS hectares).
  * Wave is the survey wave ``t``; region is ``district_code // 100`` from the
    household cover; the enumeration area is the cover's ``ea_id``.  For a test
    plot every reference row of the same served household ``i`` (any wave) or
    the same ``ea_id`` (any wave) is removed first, and the 30-plot floor is
    applied AFTER that removal.
  * A cell whose robust scale is zero or not finite is treated like a thin cell
    (widen; unusable at crop level).
Rule
  * ``S(c) = sum over the plot's usable crops of ((log(kg / area_c) - median) / scale)**2``.
    The choice is the smallest ``S``; an exact tie goes to the first candidate
    in the fixed order below and has margin 0.  Decisive iff
    ``S(runner-up) - S(best) >= 2.0``.
  * Candidates, in hectares, in this order.  Code 2: ``hectares`` (``est``),
    ``acres`` (``est * 0.404686``).  Code 3: (i) ``literal_m2`` (``est / 1e4``),
    (ii) ``square_side_m`` (``est**2 / 1e4``), (iii-a) ``perimeter_4s``
    (``(est/4)**2 / 1e4``), (iii-b) ``semi_perimeter_2s`` (``(est/2)**2 / 1e4``),
    (v) ``square_side_yd`` (``(est * 0.9144)**2 / 1e4``).  No 1,000 ha clamp.
Truth and scoring
  * Code 2 truth: the log-nearer of hectares / acres against GPS (a tie is
    acres, as in the audit).
  * Code 3: a choice is CORRECT when the chosen candidate is within a factor of
    two of GPS (``0.5 <= area_c / gps_ha <= 2``); several candidates can be.
  * "Share decisive" is over all test plots in the stated group; a plot with no
    usable crop has no choice and counts as not decisive.
  * The rule's READING is the chosen candidate when decisive, otherwise "as
    labelled" (code 2 hectares, code 3 literal m2).  Both codes.
Baselines (both codes)
  1. as labelled;
  2. all acres (``est * 0.404686``);
  3. size pattern, GPS-free: ``est < 1.0`` is read as acres, otherwise as
     labelled (cut fixed at 1.0 before measuring; 2.5 is reported beside it and
     the bar is also stated against the better of the two);
  4. enumerator leave-one-out: over the same file-scoped enumerator's OTHER
     households' GPS-positive plots of the same code (test plots or not), the
     median log ratio of each candidate area to GPS; the candidate whose median
     is nearest 0.  No such plots, or no enumerator code: as labelled.  This
     baseline uses GPS and is not available on an unmeasured plot.
Sensitivities (none is part of a bar)
  * ``direct``: a harvest row is DIRECTLY REPORTED KILOGRAMS iff its unit is
    ``Kilogramme`` served by the ``metric`` layer.  A ``50 kg Bag`` is a
    conversion.  A plot-crop is direct iff every one of its harvest rows with a
    positive ``Quantity`` is.  Two variants: test crops restricted and the
    reference unchanged; both restricted.
  * ``shipped``: kilograms with the shipped IHS5 factors, test and reference.
  * ``code3_merged``: code 3 with (v) dropped.  Declared here because it is
    visible before any data that the bar is ILL-POSED for code 3 as written:
    (ii) and (v) differ by ``2 log(0.9144) = -0.18`` log points of area, so the
    runner-up can rarely be 2.0 worse, whatever the yields say.  Results are
    reported against the bar as written; this variant is supplementary.
  * ``code3_two_readings``: code 3 with only (i) literal and (ii) squared, to
    ask whether yields agree with GPS about literal versus squared (2027-01-01).

The square-of-the-answer analysis (maintainer, 2027-01-01; GPS only)
--------------------------------------------------------------------
"A linear distance, squared" is the audit's hypothesis (ii), ``square_side_m``.
On served-owned code 3 plots with a positive estimate and a positive GPS area,
pooled and by wave-component, fixed before computing:
  (a) ``est**2 / gps_m2`` beside ``est / gps_m2``: median, quartiles, share
      within 1.25x (``[0.8, 1.25]``) and within 2x (``[0.5, 2]``).
  (b) Elasticity: ``log(gps_m2)`` on ``log(est)``; OLS with an HC1 95% interval
      and a median (LAD) regression with a percentile bootstrap interval (999
      resamples of plots, seed 1977).  Noise in ``est`` pulls both toward 0, so
      the reciprocal of the reverse OLS slope (an upper bound) and the reduced
      major axis slope are reported too.  About 2 says distances, about 1 areas.
  (c) Per plot, which of literal / squared is log-nearer GPS (a tie is literal).
      GPS-free cut: "squared iff ``est < c``", ``c`` over the midpoints of the
      distinct training values and the two trivial rules, maximising accuracy
      (ties: the smallest ``c``); scored leave-one-WAVE-out over the five waves.
  (d) Variants of the linear story: side in metres, yards (0.9144 m), feet
      (0.3048 m), paces (0.6362 m: the IHS6 manual's "50 steps by 50 steps is
      about 0.25 acres"); a perimeter (``(est/4)**2``) and a semi-perimeter;
      ranked by share within 2x, then median absolute log ratio; and the single
      scale ``k`` (side = ``k * est`` metres) with the largest share within 2x
      over a fixed log grid.  Products: perfect squares against the share
      ``mean(1 / (2 sqrt(v)))`` a smooth distribution would give, primes (a
      product of two whole dimensions of at least 2 is never prime), round
      numbers.
  (e) Literal versus squared by enumerator and district: the share of
      squared-type plots held by the top decile of enumerators (by their count
      of such plots) beside the same for all code 3 GPS plots, and the split of
      enumerators with at least 5 such plots by their squared share.
  (f) The yield test restricted to {literal, squared} (``code3_two_readings``).

The classification framing (maintainer, 2027-01-01, second message)
-------------------------------------------------------------------
Pre-registered bar for "a classifier worth proposing" (verbatim): out-of-sample
accuracy among classified ≥ 85% with ≥ 50% coverage, under BOTH validation
schemes, and no wave-component with ≥ 30 classified below 70%.  A plot is
classified when its predicted probability is ≥ 0.85; coverage against accuracy
is also reported at 0.7 / 0.8 / 0.85 / 0.9.  Fixed before any fitting:
  * Sample: every served-owned plot of the code with a positive estimate and a
    positive GPS area (with or without a harvest).
  * Label.  Code 2: the log-nearer of hectares / acres (the audit's truth).
    Code 3: the log-nearest ADMITTED reading when it is within a factor of two
    of GPS, else ``none``.  Admitted: ``literal_m2`` always; then the linear
    readings of (d) in order of their share within 2x, each admitted when that
    share exceeds the literal reading's and its area differs by at least a
    factor of two from every linear reading already admitted (so metres and
    yards, 0.84 apart, are one class).
  * Features, GPS-free for the plot itself: the number (log, whole number,
    multiple of 5, of 10, perfect square, trailing zeros, on an acre fraction
    0.25/0.5/0.75/1/1.5/2); the plot's harvest (any kilograms, log kilograms,
    number of crops, maize); the yield test's quantities under each reading
    (mean standardized distance as labelled, mean 1/scale, and ``S(c) - S(labelled)``
    clipped to +-50, with own household and EA excluded as above; 0 and a flag
    where no crop is usable); the household's other plots in the wave (count,
    share coded acres, share of this code, log ratio of the number to the median
    of its acre-coded plots' numbers); region; panel component; wave order; and
    the enumerator's tendency (class shares over that enumerator's other
    households' GPS plots of the code; it uses other plots' GPS, never the
    plot's own, and is computed once, not within folds).  Not used: tenure
    (NA from 2016-17), the planting share (categorical, mostly blank on pure
    stands), district dummies (unseen under leave-one-district-out).
  * Models, untuned: ``cut`` (a depth-1 tree on the log of the number);
    ``tree`` (depth 3, at least 20 plots a leaf, gini); ``logit`` (standardized
    features, L2 with C = 1); and ``yield_rule`` (the frozen rule over the
    label's readings; classified iff decisive; it cannot say ``none``).
    ``tree`` and ``logit`` are also fitted on nested feature sets -- ``number``,
    ``context`` (plus harvest, household, region, component), ``context_enum``
    (plus the enumerator), ``all`` (plus the yield quantities) -- to say which
    features carry the result and whether yields add anything.
  * Validation: leave-one-wave-component-out (8 folds) and
    leave-one-district-out (one fold per cover district label).
  * "Frozen best classifier": among ``cut``, ``tree`` (all) and ``logit`` (all),
    the largest minimum over the two schemes of accuracy among classified at
    0.85, among those with coverage of at least 50% under both; if none has
    that coverage, the largest minimum overall accuracy.  Refitted on all GPS
    plots and applied to the plots without GPS at the 0.85 threshold.
  * A predicted or abstained ``none`` falls back to "as labelled" for the area
    error, as a non-decisive choice does in the yield test.
"""
from __future__ import annotations

import math
from collections import OrderedDict

import numpy as np
import pandas as pd

from lsms_library import _malawi_plot_area_unit_audit as audit

ACRES_TO_HECTARES: float = audit.ACRES_TO_HECTARES
ACRES_TO_SQUARE_METERS: float = audit.ACRES_TO_SQUARE_METERS

#: Pre-registered constants.  Do not tune.
DECISIVE_MARGIN: float = 2.0
MIN_CELL: int = 30
MAD_SCALE: float = 1.4826
SIZE_PATTERN_CUT: float = 1.0
SIZE_PATTERN_CUT_ALT: float = 2.5
BAR_DECISIVE_ACCURACY: float = 0.85
BAR_WILSON_LOWER: float = 0.80
BAR_SHARE_DECISIVE: float = 0.50
BAR_CODE2_GAIN: float = 0.05
BAR_CODE3_WITHIN2: float = 0.60
BAR_COMPONENT_FLOOR: float = 0.70
BAR_COMPONENT_MIN_DECISIVE: int = 30
YARD_M: float = 0.9144
FOOT_M: float = 0.3048
PACE_M: float = math.sqrt(0.25 * ACRES_TO_SQUARE_METERS) / 50.0  # 0.6362
BOOTSTRAP_REPS: int = 999
BOOTSTRAP_SEED: int = 1977

LEVELS = ("crop_wave_region", "crop_wave", "crop")
SIZE_BINS = (("gps_lt_1_ac", 0.0, 1.0), ("gps_1_to_2_5_ac", 1.0, 2.5),
             ("gps_ge_2_5_ac", 2.5, float("inf")))
_PLOT_SENTINELS = ("Farm-level", "unknown_plot")
LABELLED = {2: "hectares", 3: "literal_m2"}
HA_ACRE_LOG_GAP: float = -math.log(ACRES_TO_HECTARES)  # 0.9046


#: Every code 3 reading, as a function of the number, in hectares.
CODE3_READINGS = OrderedDict([
    ("literal_m2", lambda e: e / 1e4),
    ("square_side_m", lambda e: e ** 2 / 1e4),
    ("perimeter_4s", lambda e: (e / 4.0) ** 2 / 1e4),
    ("semi_perimeter_2s", lambda e: (e / 2.0) ** 2 / 1e4),
    ("square_side_yd", lambda e: (e * YARD_M) ** 2 / 1e4),
    ("square_side_ft", lambda e: (e * FOOT_M) ** 2 / 1e4),
    ("square_side_pace", lambda e: (e * PACE_M) ** 2 / 1e4),
])
#: Linear scale (metres per unit of the answer) of each linear reading.
CODE3_LINEAR_SCALE = {"square_side_m": 1.0, "perimeter_4s": 0.25, "semi_perimeter_2s": 0.5,
                      "square_side_yd": YARD_M, "square_side_ft": FOOT_M, "square_side_pace": PACE_M}


def candidate_areas(unit: int, est, which="registered") -> "OrderedDict[str, np.ndarray]":
    """Candidate areas in hectares for a unit code, in the frozen order."""
    e = np.asarray(est, dtype=float)
    if unit == 2:
        return OrderedDict([("hectares", e), ("acres", e * ACRES_TO_HECTARES)])
    if unit != 3:
        raise ValueError(f"candidate_areas: unit must be 2 or 3, got {unit!r}")
    full = OrderedDict((k, f(e)) for k, f in CODE3_READINGS.items())
    registered = ("literal_m2", "square_side_m", "perimeter_4s", "semi_perimeter_2s", "square_side_yd")
    if which == "registered":
        names = registered
    elif which == "code3_merged":
        names = registered[:-1]
    elif which == "code3_two_readings":
        names = ("literal_m2", "square_side_m")
    elif isinstance(which, (tuple, list)):
        names = tuple(which)
    else:
        raise ValueError(f"candidate_areas: unknown candidate set {which!r}")
    return OrderedDict((k, full[k]) for k in names)


def wilson_lower(k: int, n: int, z: float = 1.959963984540054) -> float:
    """Lower end of the Wilson 95% interval for k successes in n trials."""
    if n <= 0:
        return float("nan")
    p = k / n
    den = 1.0 + z * z / n
    centre = p + z * z / (2 * n)
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return (centre - half) / den


def _median_scale(vals: np.ndarray) -> tuple[float, float]:
    med = float(np.median(vals))
    return med, float(MAD_SCALE * np.median(np.abs(vals - med)))


class Reference:
    """Log yields of GPS-measured code 1 plot-crops, with own-household / own-EA exclusion."""

    def __init__(self, ref: pd.DataFrame):
        need = {"j", "t", "region", "i", "ea", "ly"}
        missing = need - set(ref.columns)
        if missing:
            raise ValueError(f"Reference: missing columns {sorted(missing)}")
        self.frame = ref.reset_index(drop=True)
        self._by_crop = {}
        for j, g in self.frame.groupby("j", sort=False):
            self._by_crop[j] = (
                g["ly"].to_numpy(dtype=float),
                g["t"].astype(str).to_numpy(),
                g["region"].to_numpy(dtype=float),
                g["i"].astype(str).to_numpy(),
                g["ea"].astype(str).to_numpy(),
            )

    def stats(self, j, t, region, i, ea) -> tuple[float, float, str | None, int]:
        """(median, scale, level, n) for one test plot-crop; level None = crop unusable."""
        if j not in self._by_crop:
            return float("nan"), float("nan"), None, 0
        ly, tt, rr, ii, ee = self._by_crop[j]
        keep = (ii != str(i)) & (ee != str(ea))
        same_t = tt == str(t)
        reg = float(region) if region is not None and not pd.isna(region) else float("nan")
        masks = (
            keep & same_t & (rr == reg),
            keep & same_t,
            keep,
        )
        for level, m in zip(LEVELS, masks):
            n = int(m.sum())
            if n < MIN_CELL:
                continue
            med, scale = _median_scale(ly[m])
            if not np.isfinite(scale) or scale <= 0:
                continue
            return med, scale, level, n
        return float("nan"), float("nan"), None, 0


def build_reference(plots: pd.DataFrame, crops: pd.DataFrame) -> Reference:
    """Reference from ``plots`` (one row per plot) and ``crops`` (one per plot-crop, ``kg`` > 0)."""
    p = plots.loc[plots["unit"].eq(1).fillna(False) & plots["gps_pos"].astype(bool)]
    r = crops.merge(p[["t", "i", "plot_id", "region", "ea", "gps_acres"]],
                    on=["t", "i", "plot_id"], how="inner")
    r = r.loc[r["kg"].gt(0)]
    r = r.assign(ly=np.log(r["kg"].astype(float) / (r["gps_acres"].astype(float) * ACRES_TO_HECTARES)))
    return Reference(r[["j", "t", "region", "i", "ea", "ly"]])


def attach_reference(test_plots: pd.DataFrame, crops: pd.DataFrame, ref: Reference) -> pd.DataFrame:
    """One row per (test plot, crop) with the reference median / scale / level."""
    pc = crops.merge(test_plots[["t", "i", "plot_id", "region", "ea"]],
                     on=["t", "i", "plot_id"], how="inner")
    pc = pc.loc[pc["kg"].gt(0)].reset_index(drop=True)
    out = [ref.stats(j, t, r, i, e)
           for j, t, r, i, e in zip(pc["j"], pc["t"], pc["region"], pc["i"], pc["ea"])]
    st = pd.DataFrame(out, columns=["ref_median", "ref_scale", "ref_level", "ref_n"], index=pc.index)
    return pd.concat([pc, st], axis=1)


def choose(test_plots: pd.DataFrame, plot_crops: pd.DataFrame, which: str = "registered") -> pd.DataFrame:
    """Apply the frozen rule.  Returns ``test_plots`` plus choice columns."""
    usable = plot_crops.loc[plot_crops["ref_level"].notna()]
    groups = {k: g for k, g in usable.groupby(["t", "i", "plot_id"], sort=False)}
    n_all = plot_crops.groupby(["t", "i", "plot_id"], sort=False).size().to_dict()
    rows = []
    for t, i, pid, unit, est in zip(test_plots["t"], test_plots["i"], test_plots["plot_id"],
                                   test_plots["unit"], test_plots["est"]):
        g = groups.get((t, i, pid))
        rec = {"n_crops": int(n_all.get((t, i, pid), 0)), "n_crops_used": 0, "choice": pd.NA,
               "margin": np.nan, "decisive": False, "S_best": np.nan, "widest_level": pd.NA}
        if g is not None and len(g):
            cands = candidate_areas(int(unit), float(est), which if int(unit) == 3 else "registered")
            lkg = np.log(g["kg"].to_numpy(dtype=float))
            med = g["ref_median"].to_numpy(dtype=float)
            sc = g["ref_scale"].to_numpy(dtype=float)
            Z = [((lkg - math.log(float(a))) - med) / sc for a in cands.values()]
            S = np.array([float((z ** 2).sum()) for z in Z])
            order = np.argsort(S, kind="stable")
            best, second = int(order[0]), int(order[1])
            margin = float(S[second] - S[best])
            rec.update({
                "n_crops_used": int(len(g)),
                "choice": list(cands)[best],
                "margin": margin,
                "decisive": bool(margin >= DECISIVE_MARGIN),
                "S_best": float(S[best]),
                "widest_level": LEVELS[max(LEVELS.index(x) for x in g["ref_level"])],
            })
            for name, sv, z in zip(cands, S, Z):
                rec[f"S_{name}"] = float(sv)
                rec[f"zbar_{name}"] = float(z.mean())
            rec["inv_scale_mean"] = float((1.0 / sc).mean())
        rows.append(rec)
    res = pd.DataFrame(rows, index=test_plots.index,
                       columns=None if rows else ["n_crops", "n_crops_used", "choice", "margin",
                                                  "decisive", "S_best", "widest_level"])
    res["decisive"] = res["decisive"].astype(bool)
    return pd.concat([test_plots, res], axis=1)


def _area_of(unit: int, est: pd.Series, reading: pd.Series) -> pd.Series:
    """Area in hectares under a per-plot reading name ('acres' allowed for either code)."""
    e = est.astype(float)
    table = dict(candidate_areas(unit, e.to_numpy()))
    table["acres"] = e.to_numpy() * ACRES_TO_HECTARES
    out = np.full(len(e), np.nan)
    rd = reading.astype("string").fillna("").to_numpy()
    for name, arr in table.items():
        m = rd == name
        out[m] = arr[m]
    return pd.Series(out, index=est.index)


def enumerator_loo(test_plots: pd.DataFrame, pool: pd.DataFrame, unit: int) -> pd.Series:
    """Baseline 4: the reading an enumerator's OTHER households' GPS plots of this code support."""
    pl = pool.loc[pool["unit"].eq(unit).fillna(False) & pool["gps_pos"].astype(bool)
                  & pool["est"].gt(0).fillna(False) & pool["enum_key"].notna()]
    by_enum = {k: g for k, g in pl.groupby("enum_key", sort=False)}
    out = []
    for ek, i, in zip(test_plots["enum_key"], test_plots["i"]):
        g = by_enum.get(ek) if not pd.isna(ek) else None
        if g is not None:
            g = g.loc[g["i"].astype(str) != str(i)]
        if g is None or g.empty:
            out.append(LABELLED[unit])
            continue
        gps_ha = g["gps_acres"].to_numpy(dtype=float) * ACRES_TO_HECTARES
        cands = candidate_areas(unit, g["est"].to_numpy(dtype=float))
        meds = [abs(float(np.median(np.log(a / gps_ha)))) for a in cands.values()]
        out.append(list(cands)[int(np.argmin(meds))])
    return pd.Series(out, index=test_plots.index, dtype="string")


def _err_stats(area_ha: pd.Series, gps_ha: pd.Series) -> dict[str, float | int]:
    le = np.abs(np.log(area_ha.astype(float) / gps_ha.astype(float)))
    n = int(len(le))
    if n == 0:
        return {"n": 0, "median_abs_log_error": float("nan"), "n_within_2x": 0,
                "share_within_2x": float("nan")}
    w2 = le <= math.log(2.0) + 1e-12
    return {"n": n, "median_abs_log_error": float(np.median(le)),
            "n_within_2x": int(w2.sum()), "share_within_2x": float(w2.mean())}


def add_truth_and_readings(scored: pd.DataFrame, pool: pd.DataFrame, unit: int) -> pd.DataFrame:
    """Attach GPS truth, per-candidate within-2x flags, the rule's reading and the four baselines."""
    s = scored.copy()
    gps_ha = s["gps_acres"].astype(float) * ACRES_TO_HECTARES
    s["gps_ha"] = gps_ha
    cands = candidate_areas(unit, s["est"].to_numpy(dtype=float))
    for name, a in cands.items():
        s[f"within2_{name}"] = np.abs(np.log(a / gps_ha.to_numpy())) <= math.log(2.0) + 1e-12
    s["any_within2"] = s[[f"within2_{n}" for n in cands]].any(axis=1)
    if unit == 2:
        l_ha = np.abs(np.log(cands["hectares"] / gps_ha.to_numpy()))
        l_ac = np.abs(np.log(cands["acres"] / gps_ha.to_numpy()))
        s["truth"] = pd.Series(np.where(l_ha < l_ac, "hectares", "acres"), index=s.index, dtype="string")
        s["correct"] = (s["choice"].astype("string") == s["truth"]).fillna(False).astype(bool)
    else:
        s["truth"] = pd.NA
        ch = s["choice"].astype("string")
        corr = np.zeros(len(s), dtype=bool)
        for name in cands:
            corr |= (ch == name).fillna(False).to_numpy() & s[f"within2_{name}"].to_numpy()
        s["correct"] = corr
    lab = LABELLED[unit]
    s["reading_rule"] = s["choice"].astype("string").where(s["decisive"], lab)
    s["reading_rule_always"] = s["choice"].astype("string").fillna(lab)
    s["reading_labelled"] = lab
    s["reading_all_acres"] = "acres"
    s["reading_size"] = pd.Series(np.where(s["est"].astype(float) < SIZE_PATTERN_CUT, "acres", lab),
                                  index=s.index)
    s["reading_size_alt"] = pd.Series(
        np.where(s["est"].astype(float) < SIZE_PATTERN_CUT_ALT, "acres", lab), index=s.index)
    s["reading_enum_loo"] = enumerator_loo(s, pool, unit)
    for r in ("rule", "rule_always", "labelled", "all_acres", "size", "size_alt", "enum_loo"):
        s[f"area_{r}"] = _area_of(unit, s["est"], s[f"reading_{r}"])
    best = np.full(len(s), np.inf)
    for a in cands.values():
        best = np.minimum(best, np.abs(np.log(a / gps_ha.to_numpy())))
    s["oracle_abs_log_error"] = best
    s["size_bin"] = pd.cut(s["gps_acres"].astype(float), [0, 1.0, 2.5, np.inf], right=False,
                           labels=[b[0] for b in SIZE_BINS]).astype("string")
    s["crops_bin"] = pd.Series(np.select([s["n_crops_used"] == 0, s["n_crops_used"] == 1,
                                          s["n_crops_used"] == 2], ["0", "1", "2"], "3+"),
                               index=s.index)
    return s


BASELINES = ("labelled", "all_acres", "size", "enum_loo")


def core_metrics(s: pd.DataFrame) -> dict[str, object]:
    """Accuracy, decisiveness and error against GPS for one group of scored test plots."""
    n = int(len(s))
    chosen = s["choice"].notna()
    dec = s["decisive"].astype(bool)
    n_dec = int(dec.sum())
    k_dec = int((dec & s["correct"]).sum())
    out: dict[str, object] = {
        "n": n,
        "n_with_choice": int(chosen.sum()),
        "n_correct": int((chosen & s["correct"]).sum()),
        "accuracy_overall": float((chosen & s["correct"]).sum() / chosen.sum()) if chosen.any() else float("nan"),
        "n_decisive": n_dec,
        "share_decisive": float(n_dec / n) if n else float("nan"),
        "n_decisive_correct": k_dec,
        "accuracy_decisive": float(k_dec / n_dec) if n_dec else float("nan"),
        "wilson_lower_decisive": wilson_lower(k_dec, n_dec),
        "rule": _err_stats(s["area_rule"], s["gps_ha"]),
        "rule_always": _err_stats(s["area_rule_always"], s["gps_ha"]),
        "baselines": {b: _err_stats(s[f"area_{b}"], s["gps_ha"]) for b in BASELINES + ("size_alt",)},
        "n_any_within_2x": int(s["any_within2"].sum()),
        "share_any_within_2x": float(s["any_within2"].mean()) if n else float("nan"),
        "oracle_median_abs_log_error": float(s["oracle_abs_log_error"].median()) if n else float("nan"),
    }
    return out


def summarize(s: pd.DataFrame, unit: int) -> dict[str, object]:
    """Pooled metrics, breakdowns and the pre-registered bar for one unit code."""
    res: dict[str, object] = {"unit": unit, "pooled": core_metrics(s)}
    res["choice_counts"] = {str(k): int(v) for k, v in s["choice"].value_counts(dropna=False).items()}
    if unit == 2:
        res["truth_counts"] = {str(k): int(v) for k, v in s["truth"].value_counts().items()}
        res["confusion"] = {f"{t}->{c}": int(v) for (t, c), v in
                            s.loc[s["choice"].notna()].groupby(["truth", "choice"]).size().items()}
        res["confusion_decisive"] = {f"{t}->{c}": int(v) for (t, c), v in
                                     s.loc[s["decisive"]].groupby(["truth", "choice"]).size().items()}
    for key, col in (("by_component", "file_label"), ("by_size", "size_bin"),
                     ("by_crops", "crops_bin"), ("by_wave", "t")):
        res[key] = {str(k): core_metrics(g) for k, g in s.groupby(col, sort=True)}
    if unit == 3:
        sub = s.loc[s["any_within2"]]
        res["among_any_within_2x"] = core_metrics(sub)
        res["among_any_within_2x_by_component"] = {
            str(k): core_metrics(g) for k, g in sub.groupby("file_label", sort=True)}
    res["bar"] = evaluate_bar(res, unit)
    return res


def evaluate_bar(res: dict[str, object], unit: int) -> dict[str, object]:
    """State each pre-registered condition and whether it is met."""
    pooled = res["pooled"]
    if unit == 2:
        base, comp = pooled, res["by_component"]
    else:
        base, comp = res["among_any_within_2x"], res["among_any_within_2x_by_component"]
    conds: dict[str, object] = {
        "decisive_accuracy": base["accuracy_decisive"],
        "decisive_accuracy_ge_85": bool(base["accuracy_decisive"] >= BAR_DECISIVE_ACCURACY),
        "wilson_lower": base["wilson_lower_decisive"],
        "wilson_lower_ge_80": bool(base["wilson_lower_decisive"] >= BAR_WILSON_LOWER),
        "share_decisive": base["share_decisive"],
        "share_decisive_ge_50": bool(base["share_decisive"] >= BAR_SHARE_DECISIVE),
    }
    rule_w2 = pooled["rule"]["share_within_2x"]
    if unit == 2:
        best = max(pooled["baselines"][b]["share_within_2x"] for b in BASELINES)
        best_alt = max(best, pooled["baselines"]["size_alt"]["share_within_2x"])
        conds.update({
            "rule_share_within_2x": rule_w2,
            "best_baseline_share_within_2x": best,
            "gain_over_best_baseline": rule_w2 - best,
            "gain_ge_5pp": bool(rule_w2 - best >= BAR_CODE2_GAIN),
            "gain_over_best_baseline_incl_alt_cut": rule_w2 - best_alt,
        })
        third = conds["gain_ge_5pp"]
    else:
        conds.update({
            "rule_share_within_2x": rule_w2,
            "overall_within_2x_ge_60": bool(rule_w2 >= BAR_CODE3_WITHIN2),
        })
        third = conds["overall_within_2x_ge_60"]
    low = {k: v["accuracy_decisive"] for k, v in comp.items()
           if v["n_decisive"] >= BAR_COMPONENT_MIN_DECISIVE}
    conds["components_with_30_decisive"] = low
    conds["no_component_below_70"] = bool(all(v >= BAR_COMPONENT_FLOOR for v in low.values()))
    conds["met"] = bool(conds["decisive_accuracy_ge_85"] and conds["wilson_lower_ge_80"]
                        and conds["share_decisive_ge_50"] and third
                        and conds["no_component_below_70"])
    return conds


def reference_spread(ref: Reference, plot_crops: pd.DataFrame | None = None) -> dict[str, object]:
    """Robust scale of log yield within reference cells, against the 0.90 hectare/acre gap."""
    f = ref.frame
    rows = []
    for (j, t, r), g in f.groupby(["j", "t", "region"], sort=False):
        if len(g) >= MIN_CELL:
            med, sc = _median_scale(g["ly"].to_numpy(dtype=float))
            rows.append({"j": j, "t": t, "region": r, "n": int(len(g)), "median": med, "scale": sc})
    cells = pd.DataFrame(rows)
    out: dict[str, object] = {"n_reference_plot_crops": int(len(f)), "n_cells_ge_30": int(len(cells)),
                              "ha_acre_log_gap": HA_ACRE_LOG_GAP}
    if len(cells):
        q = cells["scale"].quantile([0.1, 0.25, 0.5, 0.75, 0.9]).tolist()
        w = np.average(cells["scale"], weights=cells["n"])
        out.update({"scale_p10": q[0], "scale_p25": q[1], "scale_median": q[2], "scale_p75": q[3],
                    "scale_p90": q[4], "scale_plot_weighted_mean": float(w),
                    "gap_over_median_scale": HA_ACRE_LOG_GAP / q[2],
                    "n_cells_scale_below_gap_half": int((cells["scale"] < HA_ACRE_LOG_GAP / 2).sum())})
        maize = cells.loc[cells["j"].astype(str).eq("Maize"), "scale"]
        if len(maize):
            out["maize_scale_median"] = float(maize.median())
    if plot_crops is not None:
        u = plot_crops.loc[plot_crops["ref_level"].notna()]
        if len(u):
            q = u["ref_scale"].quantile([0.25, 0.5, 0.75]).tolist()
            out["used"] = {"n_plot_crops": int(len(plot_crops)), "n_usable": int(len(u)),
                           "scale_p25": q[0], "scale_median": q[1], "scale_p75": q[2],
                           "levels": {str(k): int(v) for k, v in u["ref_level"].value_counts().items()},
                           # single-crop plot: expected error of choosing by the nearer of two
                           # readings 0.90 apart when log yield is normal with this scale
                           "single_crop_normal_error_at_median_scale":
                               float(0.5 * math.erfc((HA_ACRE_LOG_GAP / 2) / q[1] / math.sqrt(2)))}
    return out


# ---------------------------------------------------------------------------
# GPS-only: is the code 3 answer a linear distance?  (maintainer, 2027-01-01)
# ---------------------------------------------------------------------------

def _ratio_block(r: np.ndarray) -> dict[str, float | int]:
    r = np.asarray(r, dtype=float)
    n = int(len(r))
    if n == 0:
        return {"n": 0}
    p25, p50, p75 = np.quantile(r, [0.25, 0.5, 0.75])
    return {"n": n, "median": float(p50), "p25": float(p25), "p75": float(p75),
            "iqr_ratio": float(p75 / p25),
            "n_within_1_25x": int(((r >= 0.8) & (r <= 1.25)).sum()),
            "share_within_1_25x": float(((r >= 0.8) & (r <= 1.25)).mean()),
            "n_within_2x": int(((r >= 0.5) & (r <= 2.0)).sum()),
            "share_within_2x": float(((r >= 0.5) & (r <= 2.0)).mean()),
            "median_abs_log": float(np.median(np.abs(np.log(r))))}


def _ols(x: np.ndarray, y: np.ndarray) -> dict[str, float | int]:
    n = int(len(x))
    if n < 5 or np.std(x) == 0:
        return {"n": n, "slope": float("nan"), "lo": float("nan"), "hi": float("nan")}
    xm, ym = x.mean(), y.mean()
    sxx = float(((x - xm) ** 2).sum())
    b = float(((x - xm) * (y - ym)).sum() / sxx)
    a = ym - b * xm
    e = y - a - b * x
    var = float((((x - xm) ** 2) * e ** 2).sum() / sxx ** 2) * n / (n - 2)  # HC1
    se = math.sqrt(var)
    return {"n": n, "slope": b, "intercept": float(a), "se_hc1": se,
            "lo": b - 1.959963984540054 * se, "hi": b + 1.959963984540054 * se}


def _lad_slope(x: np.ndarray, y: np.ndarray) -> float:
    """Median-regression slope of y on x (intercept profiled out as a median)."""
    from scipy.optimize import minimize_scalar

    def obj(b):
        r = y - b * x
        return float(np.abs(r - np.median(r)).sum())

    grid = np.linspace(-6.0, 6.0, 241)
    vals = [obj(b) for b in grid]
    k = int(np.argmin(vals))
    lo, hi = grid[max(k - 1, 0)], grid[min(k + 1, len(grid) - 1)]
    res = minimize_scalar(obj, bounds=(lo, hi), method="bounded", options={"xatol": 1e-6})
    return float(res.x)


def elasticity(est: np.ndarray, gps_m2: np.ndarray, *, bootstrap: bool = True) -> dict[str, object]:
    """Slope of log(gps_m2) on log(est): OLS (HC1), LAD (bootstrap), reverse bound, RMA."""
    x = np.log(np.asarray(est, dtype=float))
    y = np.log(np.asarray(gps_m2, dtype=float))
    n = int(len(x))
    out: dict[str, object] = {"n": n, "ols": _ols(x, y)}
    if n < 5 or np.std(x) == 0:
        return out
    rev = _ols(y, x)
    out["reverse_ols_slope_log_est_on_log_gps"] = rev["slope"]
    out["reciprocal_of_reverse_slope"] = (1.0 / rev["slope"]) if rev["slope"] not in (0.0,) else float("nan")
    r = float(np.corrcoef(x, y)[0, 1])
    out["r"] = r
    out["rma_slope"] = float(np.sign(r) * np.std(y) / np.std(x))
    lad = _lad_slope(x, y)
    out["lad"] = {"slope": lad}
    if bootstrap:
        rng = np.random.default_rng(BOOTSTRAP_SEED)
        draws = np.empty(BOOTSTRAP_REPS)
        for k in range(BOOTSTRAP_REPS):
            idx = rng.integers(0, n, n)
            draws[k] = _lad_slope(x[idx], y[idx]) if np.std(x[idx]) > 0 else np.nan
        out["lad"].update({"lo": float(np.nanquantile(draws, 0.025)),
                           "hi": float(np.nanquantile(draws, 0.975)), "reps": BOOTSTRAP_REPS})
    return out


def _best_cut(est: np.ndarray, squared: np.ndarray) -> tuple[float, float]:
    """Cut c maximising accuracy of 'squared iff est < c' (ties: smallest c)."""
    u = np.unique(est)
    cuts = np.concatenate([[-np.inf], (u[:-1] + u[1:]) / 2.0, [np.inf]])
    order = np.argsort(est, kind="stable")
    e, s = est[order], squared[order].astype(int)
    csum = np.concatenate([[0], np.cumsum(s)])
    n, tot = len(e), int(s.sum())
    below = np.searchsorted(e, cuts, side="left")  # rows with est < c
    correct = csum[below] + ((n - below) - (tot - csum[below]))
    k = int(np.argmax(correct))
    return float(cuts[k]), float(correct[k] / n)


def _is_prime(v: int) -> bool:
    if v < 2:
        return False
    if v % 2 == 0:
        return v == 2
    f = 3
    while f * f <= v:
        if v % f == 0:
            return False
        f += 2
    return True


def square_reading_analysis(c3: pd.DataFrame, *, bootstrap: bool = True) -> dict[str, object]:
    """GPS-only analysis of code 3: literal m2 against the square of the answer.

    ``c3``: served-owned code 3 rows with ``est`` > 0 and ``gps_m2`` > 0, and
    columns ``t``, ``file_label``, ``enum_key``, ``district_name``.
    """
    est = c3["est"].to_numpy(dtype=float)
    m2 = c3["gps_m2"].to_numpy(dtype=float)
    lit, sq = est / m2, est ** 2 / m2
    squared = np.abs(np.log(sq)) < np.abs(np.log(lit))  # tie -> literal
    out: dict[str, object] = {"n": int(len(c3)), "hypothesis": "(ii) square_side_m"}

    def block(mask):
        return {"literal": _ratio_block(lit[mask]), "squared": _ratio_block(sq[mask]),
                "n_squared_nearer": int(squared[mask].sum()),
                "share_squared_nearer": float(squared[mask].mean()) if mask.any() else float("nan")}

    allm = np.ones(len(c3), dtype=bool)
    out["pooled"] = block(allm)
    out["by_component"] = {str(k): block((c3["file_label"] == k).to_numpy())
                           for k in sorted(c3["file_label"].unique())}
    out["elasticity"] = {"pooled": elasticity(est, m2, bootstrap=bootstrap)}
    out["elasticity"]["by_wave"] = {
        str(t): elasticity(est[(c3["t"] == t).to_numpy()], m2[(c3["t"] == t).to_numpy()],
                           bootstrap=bootstrap)
        for t in sorted(c3["t"].unique())}
    out["elasticity"]["by_component"] = {
        str(k): elasticity(est[(c3["file_label"] == k).to_numpy()], m2[(c3["file_label"] == k).to_numpy()],
                           bootstrap=False)
        for k in sorted(c3["file_label"].unique())}
    for name, mask in (("est_le_10", est <= 10), ("est_gt_10", est > 10)):
        out["elasticity"][name] = elasticity(est[mask], m2[mask], bootstrap=False)

    # (c) GPS-free cut, leave-one-wave-out
    waves = sorted(c3["t"].unique())
    tarr = c3["t"].to_numpy()
    cv_correct, folds = 0, {}
    for w in waves:
        tr, te = tarr != w, tarr == w
        if tr.sum() == 0 or te.sum() == 0:
            continue
        c, acc_tr = _best_cut(est[tr], squared[tr])
        pred = est[te] < c
        k = int((pred == squared[te]).sum())
        cv_correct += k
        folds[str(w)] = {"cut": c, "train_accuracy": acc_tr, "n_test": int(te.sum()),
                         "test_accuracy": float(k / te.sum()),
                         "test_share_squared": float(squared[te].mean())}
    c_full, acc_full = _best_cut(est, squared)
    maj = max(float(squared.mean()), 1 - float(squared.mean()))
    pred_full = est < c_full
    tpr = float((pred_full & squared).sum() / max(squared.sum(), 1))
    tnr = float((~pred_full & ~squared).sum() / max((~squared).sum(), 1))
    out["cut"] = {"full_sample_cut": c_full, "full_sample_accuracy": acc_full,
                  "full_sample_balanced_accuracy": (tpr + tnr) / 2,
                  "majority_class_accuracy": maj, "cv_accuracy": float(cv_correct / len(c3)),
                  "folds": folds,
                  "median_est_squared": float(np.median(est[squared])) if squared.any() else float("nan"),
                  "median_est_literal": float(np.median(est[~squared])) if (~squared).any() else float("nan")}

    # (d) variants of the linear story
    variants = OrderedDict([
        ("literal_m2", lit), ("side_metres", sq), ("side_yards", (est * YARD_M) ** 2 / m2),
        ("side_feet", (est * FOOT_M) ** 2 / m2), ("side_paces", (est * PACE_M) ** 2 / m2),
        ("perimeter_4s", (est / 4.0) ** 2 / m2), ("semi_perimeter_2s", (est / 2.0) ** 2 / m2),
    ])
    vb = {k: _ratio_block(v) for k, v in variants.items()}
    out["variants"] = vb
    out["variant_ranking"] = sorted(vb, key=lambda k: (-vb[k]["share_within_2x"], vb[k]["median_abs_log"]))
    ks = np.exp(np.linspace(math.log(0.1), math.log(10.0), 461))
    shares = np.array([(((k * est) ** 2 / m2 >= 0.5) & ((k * est) ** 2 / m2 <= 2.0)).mean() for k in ks])
    kbest = int(np.argmax(shares))
    out["free_scale"] = {"k_best_metres_per_unit": float(ks[kbest]),
                         "share_within_2x_at_k_best": float(shares[kbest]),
                         "k_median_fit": float(math.exp(-np.median(np.log(sq)) / 2.0))}
    isint = np.isclose(est, np.round(est), atol=1e-9) & (est >= 1)
    iv = np.round(est[isint]).astype(np.int64)
    roots = np.round(np.sqrt(iv)).astype(np.int64)
    out["number_shape"] = {
        "n_integer_ge_1": int(len(iv)),
        "n_perfect_square": int((roots * roots == iv).sum()),
        "share_perfect_square": float((roots * roots == iv).mean()) if len(iv) else float("nan"),
        "expected_share_perfect_square_smooth": float(np.mean(1.0 / (2.0 * np.sqrt(iv)))) if len(iv) else float("nan"),
        "n_prime": int(sum(_is_prime(int(v)) for v in iv)),
        "n_prime_gt_5": int(sum(_is_prime(int(v)) and v > 5 for v in iv)),
        "share_mult_5": float((iv % 5 == 0).mean()) if len(iv) else float("nan"),
        "share_mult_10": float((iv % 10 == 0).mean()) if len(iv) else float("nan"),
        "n_non_integer": int((~np.isclose(est, np.round(est), atol=1e-9)).sum()),
    }

    # (e) enumerators and districts
    ek = c3["enum_key"]
    has = ek.notna().to_numpy()
    d = pd.DataFrame({"ek": ek[has].astype(str).to_numpy(), "sq": squared[has]})
    g = d.groupby("ek")["sq"].agg(["size", "sum"])
    n_enum = int(len(g))
    top = max(1, int(math.ceil(0.10 * n_enum))) if n_enum else 0
    heavy = g.loc[g["size"] >= 5]
    hs = heavy["sum"] / heavy["size"] if len(heavy) else pd.Series(dtype=float)
    out["enumerators"] = {
        "n_enumerators": n_enum, "top_decile_n": top,
        "share_of_squared_in_top_decile": float(g["sum"].sort_values(ascending=False).head(top).sum()
                                                / max(g["sum"].sum(), 1)) if n_enum else float("nan"),
        "share_of_literal_in_top_decile": float((g["size"] - g["sum"]).sort_values(ascending=False).head(top).sum()
                                                / max((g["size"] - g["sum"]).sum(), 1)) if n_enum else float("nan"),
        "share_of_all_in_top_decile": float(g["size"].sort_values(ascending=False).head(top).sum()
                                            / max(g["size"].sum(), 1)) if n_enum else float("nan"),
        "n_with_ge_5": int(len(heavy)),
        "n_ge5_squared_share_ge_80": int((hs >= 0.8).sum()),
        "n_ge5_squared_share_le_20": int((hs <= 0.2).sum()),
        "n_ge5_mixed": int(((hs > 0.2) & (hs < 0.8)).sum()),
        "plots_ge5": int(heavy["size"].sum()) if len(heavy) else 0,
    }
    dd = pd.DataFrame({"d": c3["district_name"].astype("string").fillna("?").to_numpy(), "sq": squared})
    gd = dd.groupby("d")["sq"].agg(["size", "mean"])
    big = gd.loc[gd["size"] >= 20].sort_values("size", ascending=False)
    out["districts"] = {"n_districts": int(len(gd)), "n_with_ge_20": int(len(big)),
                        "squared_share_ge20": {str(k): {"n": int(r["size"]), "share_squared": float(r["mean"])}
                                               for k, r in big.iterrows()}}
    return out


# ---------------------------------------------------------------------------
# Held data
# ---------------------------------------------------------------------------

def _crops_frame(hk: pd.DataFrame, direct: pd.Series | None) -> pd.DataFrame:
    h = hk.reset_index()
    jcol = "j" if "j" in h.columns else "crop"
    h = h.loc[~h["plot_id"].isin(_PLOT_SENTINELS) & h["Harvest_kg"].gt(0)]
    out = pd.DataFrame({"t": h["t"].astype(str).to_numpy(), "i": h["i"].astype(str).to_numpy(),
                        "plot_id": h["plot_id"].astype(str).to_numpy(),
                        "j": h[jcol].astype(str).to_numpy(),
                        "kg": h["Harvest_kg"].to_numpy(dtype=float)})
    if direct is not None:
        out = out.merge(direct, on=["t", "i", "plot_id", "j"], how="left")
        out["direct"] = out["direct"].fillna(False).astype(bool)
    return out


def direct_flags(factors: pd.DataFrame, crop_production: pd.DataFrame) -> pd.DataFrame:
    """Per (t, i, plot_id, j): True iff every harvest row with a positive Quantity is in Kilogramme."""
    f = factors.reset_index()
    q = pd.to_numeric(crop_production["Quantity"].to_numpy(), errors="coerce")
    jcol = "j" if "j" in f.columns else "crop"
    row_direct = (f["u"].astype(str).eq("Kilogramme") & f["KgFactorSource"].astype(str).eq("metric")).to_numpy()
    d = pd.DataFrame({"t": f["t"].astype(str), "i": f["i"].astype(str), "plot_id": f["plot_id"].astype(str),
                      "j": f[jcol].astype(str), "direct": row_direct, "pos": q > 0})
    d = d.loc[d["pos"]]
    return d.groupby(["t", "i", "plot_id", "j"], sort=False)["direct"].all().reset_index()


def build_malawi_frames() -> dict[str, object]:
    """Read held data: served plots (with unit codes and GPS), and kilograms per plot-crop."""
    import lsms_library as ll
    from lsms_library import transformations as T
    from lsms_library.countries.Malawi._ import malawi as mal

    mwi = ll.Country("Malawi")
    pf = mwi.plot_features()
    cp = mwi.crop_production()
    raw = audit.load_malawi_module_c(include_refresh_copies=False)
    ui = mwi.updated_ids
    plots = pd.DataFrame({
        "t": raw["wave"].astype(str).to_numpy(),
        "i": [str(ui.get(w, {}).get(i, i)) for w, i in zip(raw["wave"], raw["i_native"])],
        "plot_id": raw["plot_id"].astype(str).to_numpy(),
        "file_label": raw["file_label"].astype(str).to_numpy(),
        "region": (pd.to_numeric(raw["district_code"], errors="coerce") // 100).to_numpy(dtype=float),
        "district_name": raw["district_name"].to_numpy(),
        "ea": raw["cover_ea_id"].astype("string").fillna("?").to_numpy(),
        "enum_key": (raw["file_label"].astype("string") + "::" + raw["enum_id"].astype("string")
                     ).where(raw["enum_id"].notna()).to_numpy(),
        "unit": raw["unit"].to_numpy(),
        "est": raw["est"].to_numpy(),
        "gps_acres": raw["gps_acres"].where(raw["gps_usable"]).to_numpy(),
        "gps_pos": raw["gps_pos"].to_numpy(dtype=bool),
        "gps_usable": raw["gps_usable"].to_numpy(dtype=bool),
        "est_ha_served": raw["est_ha_served"].to_numpy(),
        "served_area_ha": raw["served_area_ha"].to_numpy(),
    })
    plots["unit"] = pd.to_numeric(plots["unit"], errors="coerce")
    plots["est"] = pd.to_numeric(plots["est"], errors="coerce")
    plots["gps_acres"] = pd.to_numeric(plots["gps_acres"], errors="coerce")
    key = pd.MultiIndex.from_frame(plots[["t", "i", "plot_id"]])
    pfi = pf.reset_index().set_index(["t", "i", "plot_id"])
    joined = key.isin(pfi.index)
    area = pfi["Area"].reindex(key).to_numpy(dtype=float)
    mine = plots["served_area_ha"].to_numpy(dtype=float, na_value=np.nan)
    checks = {
        "n_served_owned": int(len(plots)), "n_pf": int(len(pf)),
        "n_keys_duplicated": int(key.duplicated().sum()),
        "n_joined_to_pf": int(joined.sum()),
        "n_area_mismatch": int((~np.isclose(area[joined], mine[joined], equal_nan=True)).sum()),
        "n_unjoined_with_area": int(np.isfinite(mine[~joined]).sum()),
    }
    fac = T.harvest_kg_factors(cp)
    hk = T.harvest_kg(cp)
    crops = _crops_frame(hk, direct_flags(fac, cp))
    y = T.yield_kg(cp, pf, on="plot")
    tot = crops.groupby(["t", "i", "plot_id"])["kg"].sum()
    mine_y = (tot / pfi["Area"].reindex(tot.index)).replace([np.inf, -np.inf], np.nan).dropna()
    yv = y["Yield_kg"] if "Yield_kg" in y.columns else y.iloc[:, 0]
    common = yv.index.intersection(mine_y.index)
    checks.update({
        "n_yield_kg": int(len(yv)), "n_yield_reproduced": int(len(common)),
        "yield_max_rel_diff": float(((yv[common] - mine_y[common]).abs()
                                     / yv[common].abs().clip(lower=1e-12)).max()) if len(common) else float("nan"),
        "kg_factor_sources": {str(k): int(v) for k, v in fac["KgFactorSource"].value_counts().items()},
    })
    cpr = mal.with_region(cp)
    sf = mal.crop_conversion_factors()
    hk_s = T.harvest_kg(cpr, shipped_factors=sf)
    crops_shipped = _crops_frame(hk_s, None)
    return {"plots": plots, "crops": crops, "crops_shipped": crops_shipped, "checks": checks}


def _test_plots(plots: pd.DataFrame, crops: pd.DataFrame, unit: int, *, gps: bool) -> pd.DataFrame:
    base = plots["unit"].eq(unit).fillna(False) & plots["est"].gt(0).fillna(False)
    if gps:
        base &= plots["gps_pos"]
    else:
        base &= ~plots["gps_usable"] & plots["est_ha_served"].notna()
    p = plots.loc[base]
    has = pd.MultiIndex.from_frame(p[["t", "i", "plot_id"]]).isin(
        pd.MultiIndex.from_frame(crops[["t", "i", "plot_id"]]))
    return p.assign(has_kg=has)


def run_arm(plots: pd.DataFrame, crops: pd.DataFrame, *, ref_crops: pd.DataFrame | None = None,
            which3: str = "registered") -> dict[str, object]:
    """Score one arm (one kilogram definition, one candidate set) for codes 2 and 3."""
    ref = build_reference(plots, crops if ref_crops is None else ref_crops)
    out: dict[str, object] = {}
    for unit in (2, 3):
        which = "registered" if unit == 2 else which3
        cand_all = _test_plots(plots, crops, unit, gps=True)
        tp = cand_all.loc[cand_all["has_kg"]].reset_index(drop=True)
        pc = attach_reference(tp, crops, ref)
        scored = choose(tp, pc, which)
        if which == "registered":
            scored = add_truth_and_readings(scored, plots, unit)
            summ = summarize(scored, unit)
        else:
            summ = {"note": "non-registered candidate set; see scored frame"}
        summ["n_gps_positive_est_positive"] = int(len(cand_all))
        summ["n_test_plots"] = int(len(tp))
        summ["spread"] = reference_spread(ref, pc)
        out[f"code{unit}"] = {"summary": summ, "scored": scored, "plot_crops": pc}
    out["reference"] = ref
    return out


def apply_without_gps(plots: pd.DataFrame, crops: pd.DataFrame, ref: Reference) -> dict[str, object]:
    """The frozen rule on the code 2 / code 3 plots whose ``Area`` is the estimate (no GPS)."""
    out: dict[str, object] = {}
    tot = crops.groupby(["t", "i", "plot_id"])["kg"].sum()
    for unit in (2, 3):
        cand_all = _test_plots(plots, crops, unit, gps=False)
        tp = cand_all.loc[cand_all["has_kg"]].reset_index(drop=True)
        pc = attach_reference(tp, crops, ref)
        s = choose(tp, pc, "registered")
        lab = LABELLED[unit]
        s["reading_rule"] = s["choice"].astype("string").where(s["decisive"], lab)
        s["area_labelled"] = _area_of(unit, s["est"], pd.Series(lab, index=s.index))
        s["area_rule"] = _area_of(unit, s["est"], s["reading_rule"])
        s["area_choice"] = _area_of(unit, s["est"], s["choice"].astype("string").fillna(lab))
        kg = tot.reindex(pd.MultiIndex.from_frame(s[["t", "i", "plot_id"]])).to_numpy(dtype=float)
        s["kg"] = kg
        for c in ("labelled", "rule", "choice"):
            s[f"yield_{c}"] = kg / s[f"area_{c}"].to_numpy(dtype=float)

        def q(v):
            v = pd.Series(v).dropna()
            if v.empty:
                return {"n": 0}
            a, b, c2 = v.quantile([0.25, 0.5, 0.75]).tolist()
            return {"n": int(len(v)), "p25": a, "median": b, "p75": c2, "max": float(v.max()),
                    "n_gt_10000": int((v > 10_000).sum())}

        dec = s["decisive"].astype(bool)
        out[f"code{unit}"] = {
            "n_without_gps": int(len(cand_all)), "n_with_kg": int(len(tp)),
            "n_with_choice": int(s["choice"].notna().sum()), "n_decisive": int(dec.sum()),
            "choice_counts": {str(k): int(v) for k, v in s["choice"].value_counts(dropna=False).items()},
            "decisive_choice_counts": {str(k): int(v) for k, v in s.loc[dec, "choice"].value_counts().items()},
            "yield_labelled_all": q(s["yield_labelled"]),
            "yield_rule_all": q(s["yield_rule"]),
            "yield_labelled_decisive": q(s.loc[dec, "yield_labelled"]),
            "yield_rule_decisive": q(s.loc[dec, "yield_rule"]),
            "yield_choice_all": q(s["yield_choice"]),
            "scored": s,
        }
    return out


def two_reading_agreement(scored2: pd.DataFrame) -> dict[str, object]:
    """Do yields agree with GPS about literal versus squared?  (``code3_two_readings`` arm)"""
    s = scored2.copy()
    gps_m2 = s["gps_acres"].astype(float) * ACRES_TO_SQUARE_METERS
    est = s["est"].astype(float)
    gps_sq = (np.abs(np.log(est ** 2 / gps_m2)) < np.abs(np.log(est / gps_m2))).to_numpy()
    s["gps_reading"] = np.where(gps_sq, "square_side_m", "literal_m2")
    ch = s.loc[s["choice"].notna()]
    dec = ch.loc[ch["decisive"].astype(bool)]
    agree = (ch["choice"].astype(str) == ch["gps_reading"])
    agree_d = (dec["choice"].astype(str) == dec["gps_reading"])
    return {
        "n": int(len(s)), "n_with_choice": int(len(ch)),
        "gps_counts": {str(k): int(v) for k, v in s["gps_reading"].value_counts().items()},
        "yield_counts": {str(k): int(v) for k, v in ch["choice"].value_counts().items()},
        "n_agree": int(agree.sum()), "share_agree": float(agree.mean()) if len(ch) else float("nan"),
        "n_decisive": int(len(dec)), "n_agree_decisive": int(agree_d.sum()),
        "share_agree_decisive": float(agree_d.mean()) if len(dec) else float("nan"),
        "crosstab": {f"gps:{g}|yield:{c}": int(v) for (g, c), v in
                     ch.groupby(["gps_reading", "choice"]).size().items()},
        "crosstab_decisive": {f"gps:{g}|yield:{c}": int(v) for (g, c), v in
                              dec.groupby(["gps_reading", "choice"]).size().items()},
    }


def run_malawi_plot_area_yield_test(*, bootstrap: bool = True,
                                    frames: dict[str, object] | None = None) -> dict[str, object]:
    """Run the whole pre-registered test and the GPS-only square analysis on held data."""
    fr = build_malawi_frames() if frames is None else frames
    plots, crops = fr["plots"], fr["crops"]
    main = run_arm(plots, crops)
    res: dict[str, object] = {"checks": fr["checks"], "main": main}
    res["without_gps"] = apply_without_gps(plots, crops, main["reference"])

    direct = crops.loc[crops["direct"]]
    # every crop on the plot must be direct for the plot to stay in the restricted test
    n_all = crops.groupby(["t", "i", "plot_id"]).size()
    n_dir = direct.groupby(["t", "i", "plot_id"]).size().reindex(n_all.index).fillna(0)
    full = n_all.index[(n_dir == n_all).to_numpy()]
    test_direct = direct.loc[pd.MultiIndex.from_frame(direct[["t", "i", "plot_id"]]).isin(full)]
    res["direct_test_only"] = run_arm(plots, test_direct, ref_crops=crops)
    res["direct_both"] = run_arm(plots, test_direct, ref_crops=direct)
    res["shipped"] = run_arm(plots, fr["crops_shipped"])
    res["code3_merged"] = run_arm(plots, crops, which3="code3_merged")["code3"]
    two = run_arm(plots, crops, which3="code3_two_readings")["code3"]
    res["code3_two_readings"] = two
    res["two_reading_agreement"] = two_reading_agreement(two["scored"])

    c3 = plots.loc[plots["unit"].eq(3).fillna(False) & plots["est"].gt(0).fillna(False) & plots["gps_pos"]]
    c3 = c3.assign(gps_m2=c3["gps_acres"].astype(float) * ACRES_TO_SQUARE_METERS)
    res["square"] = square_reading_analysis(c3, bootstrap=bootstrap)
    tot = crops.groupby(["t", "i", "plot_id"])["kg"].sum()
    res["classifier"] = {f"code{u}": run_classifiers(plots, crops, main["reference"], u, tot) for u in (2, 3)}
    return res


# ---------------------------------------------------------------------------
# The classification framing (maintainer, 2027-01-01)
# ---------------------------------------------------------------------------

CLASSIFY_THRESHOLD: float = 0.85
ABSTAIN_THRESHOLDS = (0.7, 0.8, 0.85, 0.9)
BAR_CLASSIFIER_ACCURACY: float = 0.85
BAR_CLASSIFIER_COVERAGE: float = 0.50
ACRE_FRACTIONS = audit.TYPICAL_ACRE_FRACTIONS
CALIBRATION_EDGES = (0.0, 0.5, 0.6, 0.7, 0.8, 0.85, 0.9, 0.95, 1.0000001)


def admitted_code3_readings(est, gps_m2) -> tuple[str, ...]:
    """The code 3 label's readings: literal, then the linear readings that earn a class."""
    e = np.asarray(est, dtype=float)
    m2 = np.asarray(gps_m2, dtype=float)

    def share(name):
        r = CODE3_READINGS[name](e) * 1e4 / m2
        return float(((r >= 0.5) & (r <= 2.0)).mean()), -float(np.median(np.abs(np.log(r))))

    lit = share("literal_m2")[0]
    admitted = ["literal_m2"]
    for name in sorted(CODE3_LINEAR_SCALE, key=lambda k: share(k), reverse=True):
        if share(name)[0] <= lit:
            continue
        k = CODE3_LINEAR_SCALE[name]
        if all(abs(2 * math.log(k / CODE3_LINEAR_SCALE[a])) >= math.log(2.0) - 1e-12
               for a in admitted if a in CODE3_LINEAR_SCALE):
            admitted.append(name)
    return tuple(admitted)


def class_labels(plots: pd.DataFrame, unit: int, readings: tuple[str, ...]) -> pd.Series:
    """GPS-nearest reading per plot (code 3: ``none`` when the nearest is not within 2x)."""
    gps_ha = plots["gps_acres"].to_numpy(dtype=float) * ACRES_TO_HECTARES
    cands = candidate_areas(unit, plots["est"].to_numpy(dtype=float), readings if unit == 3 else "registered")
    names = list(cands)
    le = np.vstack([np.abs(np.log(a / gps_ha)) for a in cands.values()])
    if unit == 2:  # tie -> acres, as the audit
        lab = np.where(le[0] < le[1], "hectares", "acres")
    else:
        k = le.argmin(axis=0)
        lab = np.array(names, dtype=object)[k]
        lab = np.where(le.min(axis=0) <= math.log(2.0) + 1e-12, lab, "none")
    return pd.Series(lab, index=plots.index, dtype="string")


def _trailing_zeros(v: float) -> int:
    if not np.isfinite(v) or v < 1 or abs(v - round(v)) > 1e-9:
        return 0
    n, k = int(round(v)), 0
    while n % 10 == 0 and n > 0:
        n //= 10
        k += 1
    return k


def build_features(plots: pd.DataFrame, crops: pd.DataFrame, ref: Reference, unit: int,
                   readings: tuple[str, ...]) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, list[str]]]:
    """GPS-free features for every plot of the code with a positive estimate.

    Returns ``(sample, X, feature_sets)``; ``sample`` keeps the plot columns, the
    label (NA without GPS) and the yield-rule choice over the label's readings.
    """
    base = plots["unit"].eq(unit).fillna(False) & plots["est"].gt(0).fillna(False)
    base &= plots["gps_pos"] | (~plots["gps_usable"] & plots["est_ha_served"].notna())
    sp = plots.loc[base].reset_index(drop=True)
    est = sp["est"].to_numpy(dtype=float)
    X = pd.DataFrame(index=sp.index)
    whole = np.isclose(est, np.round(est), atol=1e-9)
    root = np.round(np.sqrt(np.maximum(est, 0)))
    X["log_est"] = np.log(est)
    X["whole"] = whole.astype(float)
    X["mult5"] = (whole & (np.round(est) % 5 == 0)).astype(float)
    X["mult10"] = (whole & (np.round(est) % 10 == 0)).astype(float)
    X["perfect_square"] = (whole & (est > 1) & np.isclose(root * root, est)).astype(float)
    X["trailing_zeros"] = [float(_trailing_zeros(v)) for v in est]
    X["acre_fraction"] = np.isin(est, ACRE_FRACTIONS).astype(float)
    number = list(X.columns)

    key = pd.MultiIndex.from_frame(sp[["t", "i", "plot_id"]])
    g = crops.groupby(["t", "i", "plot_id"])
    tot = g["kg"].sum().reindex(key).to_numpy(dtype=float)
    X["has_kg"] = np.isfinite(tot).astype(float)
    X["log_kg"] = np.where(np.isfinite(tot), np.log(np.where(np.isfinite(tot), tot, 1.0)), 0.0)
    X["n_crops"] = g.size().reindex(key).fillna(0).to_numpy(dtype=float)
    maize = crops.loc[crops["j"].astype(str).eq("Maize")].groupby(["t", "i", "plot_id"]).size()
    X["has_maize"] = maize.reindex(key).notna().to_numpy().astype(float)

    allp = plots.loc[plots["est"].gt(0).fillna(False)]
    hh = {k: v for k, v in allp.groupby(["t", "i"], sort=False)}
    n_other, sh_acre, sh_code, lr, has_acre = [], [], [], [], []
    for t, i, pid, e in zip(sp["t"], sp["i"], sp["plot_id"], est):
        o = hh.get((t, i))
        o = o.loc[o["plot_id"] != pid] if o is not None else None
        if o is None or o.empty:
            n_other.append(0.0); sh_acre.append(0.0); sh_code.append(0.0); lr.append(0.0); has_acre.append(0.0)
            continue
        ac = o.loc[o["unit"].eq(1).fillna(False)]
        n_other.append(float(len(o)))
        sh_acre.append(float(len(ac) / len(o)))
        sh_code.append(float(o["unit"].eq(unit).fillna(False).mean()))
        has_acre.append(float(len(ac) > 0))
        lr.append(float(math.log(e / float(ac["est"].median()))) if len(ac) else 0.0)
    X["hh_other_plots"] = n_other
    X["hh_share_acre"] = sh_acre
    X["hh_share_same_code"] = sh_code
    X["hh_has_acre_plot"] = has_acre
    X["hh_log_ratio_to_acre_plots"] = lr
    for r in (1, 2, 3):
        X[f"region_{r}"] = (sp["region"].to_numpy(dtype=float) == r).astype(float)
    X["panel"] = sp["file_label"].astype(str).str.endswith("Panel").to_numpy().astype(float)
    X["wave_order"] = [float(audit.WAVES.index(t)) if t in audit.WAVES else -1.0 for t in sp["t"]]
    context = [c for c in X.columns if c not in number]

    gsp = sp.loc[sp["gps_pos"]]
    lab = class_labels(gsp, unit, readings)
    sp["label"] = lab.reindex(sp.index)
    classes = (["hectares", "acres"] if unit == 2 else list(readings) + ["none"])
    pool = gsp.assign(label=lab).loc[lambda d: d["enum_key"].notna()]
    by_enum = {k: v for k, v in pool.groupby("enum_key", sort=False)}
    cols = {c: [] for c in classes[1:]}
    n_en = []
    for ek, i in zip(sp["enum_key"], sp["i"]):
        o = by_enum.get(ek) if not pd.isna(ek) else None
        o = o.loc[o["i"].astype(str) != str(i)] if o is not None else None
        n = 0 if o is None else len(o)
        n_en.append(float(n))
        for c in classes[1:]:
            cols[c].append(float((o["label"] == c).mean()) if n else 0.0)
    enum = []
    X["enum_has"] = (np.asarray(n_en) > 0).astype(float)
    X["enum_log_n"] = np.log1p(n_en)
    enum += ["enum_has", "enum_log_n"]
    for c in classes[1:]:
        X[f"enum_share_{c}"] = cols[c]
        enum.append(f"enum_share_{c}")

    pc = attach_reference(sp, crops, ref)
    sc = choose(sp[["t", "i", "plot_id", "unit", "est"]], pc, readings if unit == 3 else "registered")
    names = list(candidate_areas(unit, 1.0, readings if unit == 3 else "registered"))
    lab0 = names[0]
    has = sc["choice"].notna().to_numpy()
    X["y_has"] = has.astype(float)
    X["y_zbar_labelled"] = np.where(has, sc.get(f"zbar_{lab0}", pd.Series(np.nan, index=sc.index)).to_numpy(dtype=float), 0.0)
    X["y_inv_scale"] = np.where(has, sc.get("inv_scale_mean", pd.Series(np.nan, index=sc.index)).to_numpy(dtype=float), 0.0)
    yld = ["y_has", "y_zbar_labelled", "y_inv_scale"]
    for nm in names[1:]:
        d = (sc.get(f"S_{nm}", pd.Series(np.nan, index=sc.index)).to_numpy(dtype=float)
             - sc.get(f"S_{lab0}", pd.Series(np.nan, index=sc.index)).to_numpy(dtype=float))
        X[f"y_dS_{nm}"] = np.where(has, np.clip(d, -50.0, 50.0), 0.0)
        yld.append(f"y_dS_{nm}")
    X = X.fillna(0.0)
    sp["yield_choice"] = sc["choice"].astype("string")
    sp["yield_decisive"] = sc["decisive"].astype(bool)
    sets = {"number": number, "context": number + context,
            "context_enum": number + context + enum, "all": number + context + enum + yld}
    return sp, X, sets


def _make_model(name: str):
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler
    from sklearn.tree import DecisionTreeClassifier

    if name == "cut":
        return DecisionTreeClassifier(max_depth=1, random_state=0)
    if name == "tree":
        return DecisionTreeClassifier(max_depth=3, min_samples_leaf=20, random_state=0)
    if name == "logit":
        return make_pipeline(StandardScaler(), LogisticRegression(C=1.0, max_iter=5000))
    raise ValueError(name)


def out_of_fold(X: pd.DataFrame, y: pd.Series, groups: pd.Series, model: str) -> pd.DataFrame:
    """Out-of-fold predicted class and its probability, leaving one group out at a time."""
    pred = pd.Series(pd.NA, index=X.index, dtype="string")
    prob = pd.Series(np.nan, index=X.index)
    gv = groups.astype("string").fillna("?")
    for gname in sorted(gv.unique()):
        te = (gv == gname).to_numpy()
        tr = ~te
        if tr.sum() == 0 or y[tr].nunique() < 2:
            pred[te] = y[tr].mode().iloc[0] if tr.sum() else pd.NA
            prob[te] = 1.0
            continue
        m = _make_model(model).fit(X.loc[tr].to_numpy(), y[tr].to_numpy())
        pp = m.predict_proba(X.loc[te].to_numpy())
        k = pp.argmax(axis=1)
        pred[te] = np.asarray(m.classes_, dtype=object)[k]
        prob[te] = pp.max(axis=1)
    return pd.DataFrame({"pred": pred, "prob": prob})


def classifier_metrics(sample: pd.DataFrame, pred: pd.Series, prob: pd.Series, unit: int,
                       classes: list[str]) -> dict[str, object]:
    """Accuracy, per-class precision / recall, confusion, calibration, abstention and area error."""
    y = sample["label"].astype(str).to_numpy()
    p = pred.astype(str).to_numpy()
    pr = prob.to_numpy(dtype=float)
    ok = p == y
    out: dict[str, object] = {"n": int(len(y)), "accuracy": float(ok.mean())}
    out["confusion"] = {f"{a}->{b}": int(((y == a) & (p == b)).sum()) for a in classes for b in classes
                        if ((y == a) & (p == b)).any()}
    out["per_class"] = {c: {"n_true": int((y == c).sum()), "n_pred": int((p == c).sum()),
                            "precision": float(ok[p == c].mean()) if (p == c).any() else float("nan"),
                            "recall": float(ok[y == c].mean()) if (y == c).any() else float("nan")}
                        for c in classes}
    cal = []
    for lo, hi in zip(CALIBRATION_EDGES[:-1], CALIBRATION_EDGES[1:]):
        m = (pr >= lo) & (pr < hi)
        if m.any():
            cal.append({"lo": lo, "hi": min(hi, 1.0), "n": int(m.sum()), "mean_prob": float(pr[m].mean()),
                        "accuracy": float(ok[m].mean())})
    out["calibration"] = cal
    out["abstain"] = {}
    for th in ABSTAIN_THRESHOLDS:
        m = pr >= th
        out["abstain"][str(th)] = {"n_classified": int(m.sum()), "coverage": float(m.mean()),
                                   "accuracy": float(ok[m].mean()) if m.any() else float("nan")}
    m = pr >= CLASSIFY_THRESHOLD
    comp = {}
    for fl in sorted(sample["file_label"].unique()):
        mm = m & (sample["file_label"] == fl).to_numpy()
        comp[str(fl)] = {"n": int((sample["file_label"] == fl).sum()), "n_classified": int(mm.sum()),
                         "accuracy": float(ok[mm].mean()) if mm.any() else float("nan")}
    out["by_component_at_0_85"] = comp
    lab = LABELLED[unit]
    gps_ha = sample["gps_acres"].astype(float) * ACRES_TO_HECTARES
    read_all = pd.Series(np.where(p == "none", lab, p), index=sample.index)
    read_abst = read_all.where(m, lab)
    est = sample["est"]

    def area(reading):
        e = est.to_numpy(dtype=float)
        a = np.full(len(e), np.nan)
        table = dict(CODE3_READINGS) if unit == 3 else {"hectares": lambda v: v, "acres": lambda v: v * ACRES_TO_HECTARES}
        for name, f in table.items():
            k = (reading.astype(str) == name).to_numpy()
            a[k] = f(e[k])
        return pd.Series(a, index=est.index)

    out["area_error_predicted"] = _err_stats(area(read_all), gps_ha)
    out["area_error_with_abstention"] = _err_stats(area(read_abst), gps_ha)
    out["area_error_labelled"] = _err_stats(area(pd.Series(lab, index=est.index)), gps_ha)
    out["n_pred_none"] = int((p == "none").sum())
    return out


def classifier_bar(by_scheme: dict[str, dict[str, object]]) -> dict[str, object]:
    """The pre-registered bar for "a classifier worth proposing"."""
    conds: dict[str, object] = {}
    met = True
    for scheme, m in by_scheme.items():
        a = m["abstain"][str(CLASSIFY_THRESHOLD)]
        low = {k: v["accuracy"] for k, v in m["by_component_at_0_85"].items()
               if v["n_classified"] >= BAR_COMPONENT_MIN_DECISIVE}
        c = {"accuracy_among_classified": a["accuracy"], "coverage": a["coverage"],
             "accuracy_ge_85": bool(a["accuracy"] >= BAR_CLASSIFIER_ACCURACY),
             "coverage_ge_50": bool(a["coverage"] >= BAR_CLASSIFIER_COVERAGE),
             "components_with_30_classified": low,
             "no_component_below_70": bool(all(v >= BAR_COMPONENT_FLOOR for v in low.values()))}
        conds[scheme] = c
        met = met and c["accuracy_ge_85"] and c["coverage_ge_50"] and c["no_component_below_70"]
    conds["met"] = bool(met)
    return conds


SCHEMES = {"leave_one_component_out": "file_label", "leave_one_district_out": "district_name"}
MODEL_GRID = (("cut", "cut"), ("tree", "number"), ("tree", "context"), ("tree", "context_enum"),
              ("tree", "all"), ("logit", "number"), ("logit", "context"), ("logit", "context_enum"),
              ("logit", "all"))
BEST_CANDIDATES = ("cut", "tree|all", "logit|all")


def run_classifiers(plots: pd.DataFrame, crops: pd.DataFrame, ref: Reference, unit: int,
                    tot_kg: pd.Series | None = None) -> dict[str, object]:
    """Fit, validate and compare the GPS-free classifiers for one unit code; apply the best."""
    c_gps = plots.loc[plots["unit"].eq(unit).fillna(False) & plots["est"].gt(0).fillna(False) & plots["gps_pos"]]
    readings = (admitted_code3_readings(c_gps["est"], c_gps["gps_acres"].astype(float) * ACRES_TO_SQUARE_METERS)
                if unit == 3 else ("hectares", "acres"))
    sample, X, sets = build_features(plots, crops, ref, unit, readings)
    classes = ["hectares", "acres"] if unit == 2 else list(readings) + ["none"]
    g = sample["gps_pos"].to_numpy()
    S, Xg = sample.loc[g].reset_index(drop=True), X.loc[g].reset_index(drop=True)
    y = S["label"]
    out: dict[str, object] = {"unit": unit, "readings": list(readings), "classes": classes,
                              "n": int(len(S)), "feature_sets": sets,
                              "class_counts": {c: int((y == c).sum()) for c in classes},
                              "n_folds": {k: int(S[v].astype("string").fillna("?").nunique())
                                          for k, v in SCHEMES.items()}}
    models: dict[str, object] = {}
    for model, fs in MODEL_GRID:
        cols = ["log_est"] if model == "cut" else sets[fs]
        name = "cut" if model == "cut" else f"{model}|{fs}"
        per = {}
        for scheme, gcol in SCHEMES.items():
            oof = out_of_fold(Xg[cols], y, S[gcol], model)
            per[scheme] = classifier_metrics(S, oof["pred"], oof["prob"], unit, classes)
        models[name] = {"schemes": per, "bar": classifier_bar(per)}
    # the yield rule alone: classified iff decisive; same metrics under both labels of "scheme"
    yp = S["yield_choice"].fillna(LABELLED[unit])
    yprob = pd.Series(np.where(S["yield_decisive"], 1.0, 0.0), index=S.index)
    ym = classifier_metrics(S, yp, yprob, unit, classes)
    models["yield_rule"] = {"schemes": {k: ym for k in SCHEMES}, "bar": classifier_bar({k: ym for k in SCHEMES}),
                            "n_with_choice": int(S["yield_choice"].notna().sum())}
    out["models"] = models

    def rank(name):
        per = models[name]["schemes"]
        cov = min(m["abstain"][str(CLASSIFY_THRESHOLD)]["coverage"] for m in per.values())
        acc = min(m["abstain"][str(CLASSIFY_THRESHOLD)]["accuracy"] for m in per.values())
        return cov, (acc if np.isfinite(acc) else -1.0), min(m["accuracy"] for m in per.values())

    eligible = [n for n in BEST_CANDIDATES if rank(n)[0] >= BAR_CLASSIFIER_COVERAGE]
    best = (max(eligible, key=lambda n: rank(n)[1]) if eligible
            else max(BEST_CANDIDATES, key=lambda n: rank(n)[2]))
    out["best"] = {"name": best, "selected_by": "accuracy_at_0.85" if eligible else "overall_accuracy"}

    # inspection: full-sample fits
    from sklearn.tree import export_text
    tree = _make_model("tree").fit(Xg[sets["all"]].to_numpy(), y.to_numpy())
    out["tree_all_text"] = export_text(tree, feature_names=sets["all"])
    out["tree_all_importance"] = {f: float(v) for f, v in zip(sets["all"], tree.feature_importances_) if v > 0}
    tree_n = _make_model("tree").fit(Xg[sets["number"]].to_numpy(), y.to_numpy())
    out["tree_number_text"] = export_text(tree_n, feature_names=sets["number"])
    cut = _make_model("cut").fit(Xg[["log_est"]].to_numpy(), y.to_numpy())
    out["cut_full_sample"] = {"est_cut": float(math.exp(cut.tree_.threshold[0])) if cut.tree_.node_count > 1 else None,
                              "text": export_text(cut, feature_names=["log_est"])}
    logit = _make_model("logit").fit(Xg[sets["all"]].to_numpy(), y.to_numpy())
    lr = logit.steps[-1][1]
    coef = np.atleast_2d(lr.coef_)
    out["logit_all_coef"] = {str(c): {f: float(v) for f, v in zip(sets["all"], row)}
                             for c, row in zip(lr.classes_ if coef.shape[0] > 1 else [lr.classes_[1]], coef)}

    # apply the frozen best classifier to the plots without GPS
    model, fs = ("cut", "cut") if best == "cut" else tuple(best.split("|"))
    cols = ["log_est"] if model == "cut" else sets[fs]
    fit = _make_model(model).fit(Xg[cols].to_numpy(), y.to_numpy())
    N, Xn = sample.loc[~g].reset_index(drop=True), X.loc[~g].reset_index(drop=True)
    app: dict[str, object] = {"n": int(len(N))}
    if len(N):
        pp = fit.predict_proba(Xn[cols].to_numpy())
        pred = np.asarray(fit.classes_, dtype=object)[pp.argmax(axis=1)]
        prob = pp.max(axis=1)
        cl = prob >= CLASSIFY_THRESHOLD
        lab = LABELLED[unit]
        reading = np.where(cl & (pred != "none"), pred, lab)
        table = dict(CODE3_READINGS) if unit == 3 else {"hectares": lambda v: v, "acres": lambda v: v * ACRES_TO_HECTARES}
        e = N["est"].to_numpy(dtype=float)
        a_lab = table[lab](e)
        a_new = np.array([table[r](v) for r, v in zip(reading, e)], dtype=float)
        app.update({
            "pred_counts": {str(k): int(v) for k, v in pd.Series(pred).value_counts().items()},
            "n_classified": int(cl.sum()), "n_abstained": int((~cl).sum()),
            "classified_counts": {str(k): int(v) for k, v in pd.Series(pred[cl]).value_counts().items()},
            "n_area_changed": int((~np.isclose(a_lab, a_new)).sum()),
            "sum_area_labelled_ha": float(a_lab.sum()), "sum_area_classified_ha": float(a_new.sum()),
            "median_area_labelled_ha": float(np.median(a_lab)), "median_area_classified_ha": float(np.median(a_new)),
        })
        if tot_kg is not None:
            kg = tot_kg.reindex(pd.MultiIndex.from_frame(N[["t", "i", "plot_id"]])).to_numpy(dtype=float)
            hv = np.isfinite(kg)
            for nm, a in (("labelled", a_lab), ("classified", a_new)):
                yv = kg[hv] / a[hv]
                app[f"yield_{nm}"] = ({"n": int(hv.sum()), "p25": float(np.quantile(yv, 0.25)),
                                       "median": float(np.median(yv)), "p75": float(np.quantile(yv, 0.75)),
                                       "max": float(yv.max()), "n_gt_10000": int((yv > 10_000).sum())}
                                      if hv.any() else {"n": 0})
            ch = hv & ~np.isclose(a_lab, a_new)
            app["yield_changed_plots"] = ({"n": int(ch.sum()),
                                           "median_labelled": float(np.median(kg[ch] / a_lab[ch])),
                                           "median_classified": float(np.median(kg[ch] / a_new[ch]))}
                                          if ch.any() else {"n": 0})
        app["frame"] = N.assign(pred=pred, prob=prob, reading=reading, area_labelled_ha=a_lab, area_classified_ha=a_new)
    out["without_gps"] = app
    return out
