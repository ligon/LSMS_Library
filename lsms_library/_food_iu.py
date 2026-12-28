"""Read-time mass and volume annotations on one country's native food reports."""

from __future__ import annotations

from functools import lru_cache
import re

import numpy as np
import pandas as pd

from . import transformations as T


IU_COLUMNS = ("Quantity_iu", "iu", "Quantity_iu_se", "iu_source", "iu_rung")

# A range, threshold, fraction of a package or multipack can contain a
# perfectly readable size. It cannot supply a fixed offset for the fit.
_UNCERTAIN_SIZE = re.compile(
    r"\d\s*(?:[-–—x]|to)\s*\d|(?:^|[\s(])[-−x]\s*\d|[<>≤≥±~≈×*+%?]"
)
# Match words after removing the size. A word boundary alone cannot
# separate a qualifier from a digit in e.g. "under1kg" or "deux500ml".
_SIZE_QUALIFIER = re.compile(
    # A fraction can run into the container name, as in "halfsack".
    r"\b(?:half|quarter|demi|moiti[ée])"
    r"|\b(?:up(?:to|wards?)?|down(?:wards?)?|above|below|over|under|or"
    r"|at[\s-]*(?:least|most)|(?:less|more)(?:than)?|smaller|larger|greater"
    r"|min(?:imum)?|max(?:imum)?|about|around|roughly|approx(?:imately)?"
    r"|halves|thirds?|part|fraction|double|triple|pair|dozen"
    r"|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve"
    r"|environ|(?:moins|plus)(?:de)?|jusqu['’]?[aà]|quarts?|tiers|paire|douzaine"
    r"|deux|trois|quatre|cinq|sept|huit|neuf|dix|onze|douze)\b"
)
# Whole labels that name a fraction of a metric unit and nothing else
# (issue 2035). They are matched exactly, never searched for, so a half
# bottle, a quarter bag or a Demi-Yorouba keeps the qualifier guard above.
# The table has no country scope: every country serving one of these
# spellings reads it. Of the 20 food_acquired countries that build, three
# do: Burkina Faso, Malawi and Senegal (review of PR 2171, 2026-12-18).
_NAMED_FRACTIONS = {
    # Burkina Faso EMC 2014 codebook spellings and the labels the country
    # serves for them (Burkina_Faso/_/categorical_mapping.org, table u).
    # Senegal's EHCVM codes 565 and 566 serve "Quart de litre" and
    # "Demi-litre" (Senegal/_/categorical_mapping.org, table u) on
    # size-free rows. Its 2018-19 soya oil medians (225, 450 and 900 FCFA
    # per quarter litre, half litre and litre) fit the reading; its unit
    # weights give 0.25 kg and 0.43 kg (Senegal/_/CONTENTS.org, 2026-12-18).
    "demi kg": ("kg", .5), "demi-kg": ("kg", .5),
    "quart de kg": ("kg", .25), "quart-kg": ("kg", .25),
    "demi litre": ("L", .5), "demi-litre": ("L", .5),
    "quart de litre": ("L", .25), "quart-litre": ("L", .25),
    # Malawi other-specify answers that state no container.
    "half kg": ("kg", .5), "quarter kg": ("kg", .25), "half liter": ("L", .5),
}


def _mass_conflict(coded, total):
    # Survey fields often came through single precision. Use the conversion
    # tolerance in nigeria_harvest, including zero absolute tolerance at zero.
    return (np.isfinite(coded) & np.isfinite(total)
            & ~np.isclose(coded, total, rtol=1e-6, atol=0))


def _read_size(label):
    """Return dimension, multiplier and whether an ambiguous size was seen."""
    if not isinstance(label, str):
        return None, np.nan, False
    # A cubic centimetre is a millilitre. Leaving that spelling to the
    # mass ladder would let the price ratio redefine it in kilograms.
    text = re.sub(r"(?<![a-z])(?:cubic centimet(?:er|re)s?|cm[³3])\b", "ml",
                  label.strip().lower())
    # Only the qualified spelling establishes that a ton means a tonne.
    text = re.sub(r"(?<![a-z])metric[ -]+ton(?:ne)?s?\b", "tonne", text)
    text = text.replace("milliliter", "millilitre").replace("centiliter", "centilitre")
    named = _NAMED_FRACTIONS.get(" ".join(text.split()))
    if named is not None:
        return named[0], named[1], False
    if text in T.KNOWN_METRIC:
        unit = "L" if text in T._FLUID_UNITS else "kg"
        return unit, float(T.KNOWN_METRIC[text]), False

    sizes = []
    for pattern, scale, volume in T._EXPLICIT_METRIC_PATTERNS:
        if pattern.fullmatch("1 " + text):  # Bare abbreviations such as "ltr".
            return ("L" if volume else "kg"), float(scale), False
        sizes.extend((m, volume) for m in pattern.finditer(text))
    # "1 kg/L" also has two units even though only one has a number.
    remainder = text
    if len(sizes) == 1:
        match, _ = sizes[0]
        remainder = text[:match.start()] + " " + text[match.end():]
    # Include parser aliases (e.g. ltr) when looking for a second unit.
    extra = {word for word in re.findall(r"[a-z]+", remainder)
             if word in T.KNOWN_METRIC or any(pattern.fullmatch("1 " + word)
                                             for pattern, _, _ in T._EXPLICIT_METRIC_PATTERNS)}
    if not sizes and not extra:
        return None, np.nan, False
    fluid = any(volume for _, volume in sizes) or extra.intersection(T._FLUID_UNITS)
    unit = "L" if fluid else "kg"
    factor = T._parse_explicit_metric(text)
    # An additional number can be a pack count, a fraction of the
    # package or another endpoint. A questionnaire code can also look
    # like a package size (#1454).
    if (len(sizes) != 1 or extra or any(c.isnumeric() for c in remainder)
            or _UNCERTAIN_SIZE.search(text) or _SIZE_QUALIFIER.search(remainder)
            or re.fullmatch(r"\d+\.\s+\D+", text)
            or factor is None or not np.isfinite(factor) or factor <= 0):
        return unit, np.nan, True
    return unit, float(factor), False


@lru_cache(maxsize=2048)
def explicit_unit(label: object) -> tuple[str, float] | None:
    """Return the dimension and scale of a single stated size, if defined.

    Use the ladder's unit and number vocabulary (metrology-iu ledger §2),
    plus the whole-label fractions in _NAMED_FRACTIONS, which the ladder's
    kg modes do not read. The parser's volume scales count litres here.
    No density enters.
    """
    unit, scale, ambiguous = _read_size(label)
    return None if unit is None or ambiguous else (unit, scale)


def _unit_info(units, unit_kg):
    """Resolve each distinct spelling once, then expand in report order."""
    codes, labels = pd.factorize(units, use_na_sentinel=False)
    vocabulary = pd.DataFrame({"u": labels.astype("string").str.strip()})
    declared = T._declared_kg_factors(vocabulary, unit_kg)[0] if unit_kg else None
    currency = T._is_currency_denominated(vocabulary["u"])
    missing = T._unit_sentinel_mask(vocabulary)
    volume = np.zeros(len(labels), dtype=bool)
    scale = np.full(len(labels), np.nan)
    ambiguous = np.zeros(len(labels), dtype=bool)
    seeds = {}
    for i, label in enumerate(labels):
        if currency[i] or missing[i]:
            continue
        unit, scale[i], ambiguous[i] = _read_size(label)
        volume[i] = unit == "L"
        if volume[i] or ambiguous[i]:
            continue
        # Declarations outrank generic mass spellings (#919). Never promote
        # a declaration to a definition with a known zero standard error.
        key = str(label).lower()
        if declared is not None and np.isfinite(declared[i]):
            seeds[key] = declared[i]
            scale[i] = np.nan
        elif np.isfinite(scale[i]):
            seeds[key] = scale[i]
    return seeds, scale[codes], volume[codes], currency[codes], ambiguous[codes]


class _Reports:
    """Native responses and positional masks shared by both read paths."""

    def __init__(self, df, unit_kg=None):
        collisions = set(IU_COLUMNS).intersection(df.columns)
        if collisions:
            raise ValueError(f"Food IU columns already present: {sorted(collisions)}")
        self.native = df
        self.has_unit = "u" in df.index.names or "u" in df.columns
        # A value-only instrument can have no unit field at all. A
        # temporary missing level leaves its original report unchanged.
        self.work, _ = T._with_u_in_index(df if self.has_unit else df.assign(u=pd.NA))
        # Keep round-specific unit rules and wave selection in sync even
        # when the caller has moved t out of the native index.
        if "t" in self.work and "t" not in self.work.index.names:
            self.work = self.work.set_index("t", append=True)
        self.seeds, scale, self.volume, currency, self.ambiguous = _unit_info(
            self.work.index.get_level_values("u"), unit_kg
        )
        self.blocked = self.ambiguous.copy()
        q = self.quantity = (T._as_float(df["Quantity"]) if "Quantity" in df
                             else np.full(len(df), np.nan))
        self.valid = np.isfinite(q) & (q >= 0) & ~currency
        with np.errstate(over="ignore", invalid="ignore"):
            self.coded = q * scale
        self.total = np.full(len(df), np.nan)
        self.conflict = np.zeros(len(df), dtype=bool)
        if "Quantity_kg" in df:
            total = T._as_float(df["Quantity_kg"])
            # A finite per-line total already incorporates the count. A
            # positive count and a zero mass (or vice versa) cannot agree.
            usable = (self.valid & np.isfinite(total)
                      & (total >= 0) & ((q == 0) == (total == 0)))
            # A separate mass can coexist with a stated volume. Keep the
            # volume and let it inform litre prices only.
            self.total[usable & ~self.volume] = total[usable & ~self.volume]
            # Do not quietly price an invalid survey mass as if it were absent.
            self.blocked |= df["Quantity_kg"].notna().to_numpy() & ~usable
            self.conflict = ~self.volume & _mass_conflict(self.coded, total)

    def evidence(self, allow_inferred):
        """Expose only ladder inputs. Keep bills on the native frame intact."""
        columns = [c for c in ("s", "j", "Derivation") if c in self.work]
        evidence = self.work[columns].copy()
        evidence["Quantity"] = self.quantity
        if "Quantity_kg" in self.work:
            evidence["Quantity_kg"] = self.total
        if allow_inferred and "Expenditure" in self.work:
            # volume_as_mass=False alone still allows price inference for a
            # litre and a litre's survey kg could anchor another unit's price.
            bill = T._as_float(self.work["Expenditure"])
            priced = self.valid & (self.quantity > 0) & np.isfinite(bill) & (bill > 0)
            donor = priced & ~self.volume & ~self.blocked & ~self.conflict
            # The legacy price baseline uses its own fixed mass scales.
            # A country override makes that baseline inapplicable here.
            overridden = [u for u, kg in T._BASELINE_UNIT_CONVERSION.items()
                          if u in self.seeds and self.seeds[u] != kg]
            if overridden:
                units = self.work.index.get_level_values("u").astype(str).str.lower()
                donor &= ~units.isin(overridden)
            evidence["Expenditure"] = np.where(donor, bill, np.nan)
        return evidence

    def ladder_factors(self, allow_inferred, no_kg, serve_waves=None):
        """Existing mass ladder, including declarations and country vetoes."""
        return T.food_kg_factors(
            self.evidence(allow_inferred), volume_as_mass=False, unit_kg=self.seeds,
            no_kg=no_kg, serve_waves=serve_waves,
        )[["kg_per_unit", "KgFactorSource"]]

    def serve(self, rows=slice(None), factors=None):
        """Apply an optional row-aligned ladder to gaps in the reports."""
        result = self.native.iloc[rows].copy(deep=False)
        amount = self.total[rows].copy()
        source = np.full(len(result), "survey_kg", dtype=object)
        rung = source.copy()
        coded = self.coded[rows]
        exact = np.isfinite(coded)
        if factors is not None:
            fill = self.valid[rows] & ~exact & ~np.isfinite(amount) & ~self.blocked[rows]
            rung[fill] = factors["KgFactorSource"].to_numpy()[fill]
            source[fill] = "price_equivalent"
            source[rung == "metric"] = "declared"
            # Ledger 2484 §4. Retain the release wave in iu_rung.
            if "kg_source_wave" in factors:
                borrowed = rung == "published"
                source[borrowed] = "borrowed"
                rung[borrowed] = "published/" + factors["kg_source_wave"].to_numpy()[borrowed]
            with np.errstate(over="ignore", invalid="ignore"):
                amount[fill] = self.quantity[rows][fill] * factors["kg_per_unit"].to_numpy()[fill]

        amount[exact] = coded[exact]
        source[exact] = "exact"
        rung[exact] = "metric"
        rung[self.conflict[rows]] = "metric_vs_survey_kg"
        resolved = self.valid[rows] & np.isfinite(amount)
        source[~resolved] = "unsupported"
        rung[~resolved] = "none"

        result["Quantity_iu"] = np.where(resolved, amount, np.nan)
        result["iu"] = pd.array(np.where(self.volume[rows], "L", "kg"), dtype="string")
        result.loc[~resolved, "iu"] = pd.NA
        se = np.where(resolved & exact, 0.0, np.nan)
        if factors is not None and "equivalent_se_log" in factors:
            inferred = source == "price_equivalent"
            se[inferred] = amount[inferred] * factors.equivalent_se_log.to_numpy()[inferred]
        result["Quantity_iu_se"] = se
        result["iu_source"] = pd.array(source, dtype="string")
        result["iu_rung"] = pd.array(rung, dtype="string")
        return result


def annotate_reported(df):
    """Convert as coded and retain survey totals, without consulting a ladder."""
    return _Reports(df).serve()


def annotate_food(df, *, unit_kg=None, no_kg=None, serve_waves=None, allow_inferred=True,
                  infer=None):
    """Add IU values to the original reports without changing their grain.

    A stated mass or volume is converted as coded. A conflicting reported
    mass remains visible in Quantity_kg. A survey total for a local measure
    is already the whole line's kg, including when the native unit is unknown.
    Otherwise use country declarations and, if enabled, the existing per-row
    price ladder or selected back-ups. A no_kg cell vetoes inference (#1042).

    Quantity_iu_se is in levels, zero for a definition conditional on the code
    and missing when the evidence gives no standard error. iu_rung identifies
    the ladder layer, including its separate non-purchase fallbacks. A missing
    or negative count and a currency-only report never produce an IU value.
    """
    reports = _Reports(df, unit_kg)
    # Pool over every wave, then apply exactly the same slice to both sides
    # (#1487). A join on a repeated native index would multiply reports.
    if serve_waves is not None:
        serve_waves = tuple(serve_waves)
    rows = T._served_rows(reports.work, serve_waves)
    if rows is None:
        rows = slice(None)
    if not reports.has_unit or "Quantity" not in df:
        return reports.serve(rows)
    if allow_inferred and infer is not None:
        factors = infer(reports, no_kg).iloc[rows]
    else:
        factors = reports.ladder_factors(allow_inferred, no_kg, serve_waves)
    return reports.serve(rows, factors)
