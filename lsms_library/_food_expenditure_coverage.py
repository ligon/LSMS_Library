"""Purchase coverage (#1985) and reviewed total-basis expenditure gaps (#828).

The purchase report counts the input evidence for all sources with an
explicit purchase role. The reviewed registry below applies only to
non-purchase valuation.

This is post-read disclosure, not a source reader or a valuation rule.  It
counts the served acquisitions that a reviewed producer leaves unvalued; it
changes no value, row or default.  It is neither a decode nor a registered
derivation: nothing is constructed and nothing new is served.

Scope is a registry of reviewed ``(country, t)`` cells, keyed by the served
``t``.  Each cell names, per non-purchase role, the released source and the
producer that leaves the role's value missing.  The six EHCVM cells of #1891
come first and are unchanged.  Cells added under ruling R6 (2026-12-11,
"census, then extend") follow a per-wave census of which ``s`` roles carry
``Expenditure`` in the served ``food_acquired``.

``value_question`` states the evidence for the missing value, per role:

``"not_asked"``
    A questionnaire for that wave was read (here, or verbatim in the
    country's CONTENTS.org) and the role's answer boxes hold no money field.
``"no_released_value_field"``
    Only the released file was read: it carries no value variable for the
    role, and its labels name a quantity question.  The instrument was not
    read, so this does not say whether the question was asked.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
import warnings

import numpy as np
import pandas as pd

from .errors import FoodExpenditureCoverageWarning
from .transformations import VALUATION_RUNGS, _is_currency_denominated


ATTRS_KEY = "food_expenditure_coverage"
PURCHASE_ATTRS_KEY = "food_purchase_coverage"

# Primary food_acquired bindings in the shipped wave /_/data_info.yml.
# Only these releases and their mapping.py::food_acquired hooks were
# reviewed. Burkina 2021-22 binds both components of the round, the panel
# (WB 6224) and the cross-section (WB 6277), whose section 7B is the same
# instrument with the same s07bq04 / s07bq05 questions (GH #1276); its
# record names both files, in the binding's order.
_SOURCE_FILES = {
    "Burkina_Faso": {
        "2018-19": "s07b_me_bfa2018.dta",
        "2021-22": ("Panel/s07b_me_bfa2021.dta", "Cross_Section/s07b_me_bfa2021.dta"),
    },
    "Mali": {
        "2018-19": "s07b_me_mli2018.dta",
        "2021-22": "s07b_me_mli2021.dta",
    },
    "Niger": {
        "2018-19": "s07b_me_ner2018.dta",
        "2021-22": "s07b_me_ner2021.dta",
    },
}
# EHCVM section 7B; see each country's CONTENTS.org #876 and ehcvm.py.
# These are instrument declarations, not inferences from an absent row.
_QUANTITY_FIELDS = {"produced": "s07bq04", "inkind": "s07bq05"}


VALUE_QUESTIONS = ("not_asked", "no_released_value_field")


def _role(file, section, field, producer, value_question="not_asked"):
    """One reviewed role.  Keys and order are the #1891 record's."""
    if value_question not in VALUE_QUESTIONS:
        raise ValueError(f"value_question {value_question!r} not in {VALUE_QUESTIONS}")
    return {
        "file": file,
        "section": section,
        "quantity_question": "asked",
        "quantity_field": field,
        "value_question": value_question,
        "producer": producer,
        "producer_value": "unvalued",
    }


def _roles(file, section, fields, producer, value_question="not_asked"):
    """``fields`` maps each non-purchase role to its released quantity field.

    ``file`` is a path under the country directory, or a list of paths where
    the served wave is built from more than one released file.  Where those
    files are different forms with their own variable names (Tanzania 2020-21,
    J1 and J1A), ``section`` and each field are lists parallel to ``file``.
    ``value_question`` may be one value for every role or a ``{role: value}``.
    """
    vq = value_question if isinstance(value_question, dict) else dict.fromkeys(
        fields, value_question)
    return {role: _role(file, section, field, producer, vq[role])
            for role, field in fields.items()}


# Reviewed cells, keyed by the served ``t`` (``Country.waves``).
_REVIEWED_SOURCES = {
    country: {
        wave: _roles(f"{wave}/Data/{file}" if isinstance(file, str)
                     else [f"{wave}/Data/{f}" for f in file], "7B", _QUANTITY_FIELDS,
                     f"{wave}/_/mapping.py::food_acquired")
        for wave, file in files.items()
    }
    for country, files in _SOURCE_FILES.items()
}


# Ethiopia ESS (GH #828, R6).  Section 5A (ESS1-3) / 6A (ESS4-5) asks Q3
# purchased quantity, Q4 spend, Q5 own production and Q6 gifts and other
# sources; Q4 is the only money field.  The wave scripts bind Q5 and Q6 and
# ``ethiopia.food_acquired`` serves them with NaN Expenditure
# (Ethiopia/_/CONTENTS.org, "The ESS asks NO value of own-consumption";
# GH #874).  Questionnaire read: ESS1 and ESS2 (section 5A header, one BIRR
# column, on Q4), ESS3 (quoted verbatim in CONTENTS.org) and ESS5 (the 6A
# question list of the .xls instrument).  ESS4: no questionnaire text could
# be read, so only its release labels ("5a. How much comes from own-
# production? Quantity") stand behind it.
_ETHIOPIA_PRODUCER = "_/ethiopia.py::food_acquired"
_ESS_5A = {"produced": "hh_s5aq05_a", "inkind": "hh_s5aq06_a"}
_ESS_6A = {"produced": "s6aq05a", "inkind": "s6aq06a"}
_REVIEWED_SOURCES["Ethiopia"] = {
    "2011-12": _roles("2011-12/Data/sect5a_hh_w1.dta", "5A", _ESS_5A,
                      _ETHIOPIA_PRODUCER),
    "2013-14": _roles("2013-14/Data/sect5a_hh_w2.dta", "5A", _ESS_5A,
                      _ETHIOPIA_PRODUCER),
    "2015-16": _roles("2015-16/Data/sect5a_hh_w3.dta", "5A", _ESS_5A,
                      _ETHIOPIA_PRODUCER),
    "2018-19": _roles("2018-19/Data/sect6a_hh_w4.dta", "6A", _ESS_6A,
                      _ETHIOPIA_PRODUCER, "no_released_value_field"),
    "2021-22": _roles("2021-22/Data/sect6a_hh_w5.dta", "6A", _ESS_6A,
                      _ETHIOPIA_PRODUCER),
}

# Malawi IHS2-IHS6 and IHPS (GH #828, R6).  Module G (Module I in IHS2) asks
# G04 purchases, G05 "How much did you spend?" (MK), G06 "How much came from
# own-production?" and G07 "How much came from gifts and other sources?",
# the last two as quantity + unit only.  ``malawi.food_acquired_to_canonical``
# serves G06/G07 with NaN Expenditure.  Questionnaire read (Module G header
# row, one MK column, on G05): IHS3, IHPS 2013, IHS5/IHPS 2019 and
# IHS6/IHPS 2024.  IHS2 (no text could be read from the held PDF) and
# 2016-17 (the IHS4 questionnaire is held, the IHPS 2016 one that fielded
# the panel file is not) rest on the release labels alone.  From 2016-17 a
# wave is built from a cross-section and a panel file; both are named.
_MALAWI_PRODUCER = "_/malawi.py::food_acquired_to_canonical"
_MALAWI_G = {"produced": "hh_g06a", "inkind": "hh_g07a"}
_REVIEWED_SOURCES["Malawi"] = {
    "2004-05": _roles("2004-05/Data/sec_i.dta", "I",
                      {"produced": "i06a", "inkind": "i07a"},
                      _MALAWI_PRODUCER, "no_released_value_field"),
    "2010-11": _roles("2010-11/Data/Full_Sample/Household/hh_mod_g1.dta", "G",
                      _MALAWI_G, _MALAWI_PRODUCER),
    "2013-14": _roles("2013-14/Data/HH_MOD_G1_13.dta", "G",
                      _MALAWI_G, _MALAWI_PRODUCER),
    "2016-17": _roles(["2016-17/Data/Cross_Sectional/hh_mod_g1.dta",
                       "2016-17/Data/Panel/hh_mod_g1_16.dta"], "G",
                      _MALAWI_G, _MALAWI_PRODUCER, "no_released_value_field"),
    "2019-20": _roles(["2019-20/Data/Cross_Sectional/HH_MOD_G1.dta",
                       "2019-20/Data/Panel/hh_mod_g1_19.dta"], "G",
                      _MALAWI_G, _MALAWI_PRODUCER),
    "2024-25": _roles(["2024-25/Data/Cross_Sectional/hh_mod_g1.dta",
                       "2024-25/Data/Panel/hh_mod_g1_24.dta"], "G",
                      _MALAWI_G, _MALAWI_PRODUCER),
}

# Mali EACI 2014-15 (GH #828, R6).  Section 13 prints the answer boxes
# (13.03) achetees QUANTITE | UNITE | MONTANT EN FCFA, (13.04) propre
# production QUANTITE | UNITE and (13.05) cadeau / troc QUANTITE | UNITE
# (quoted in Mali/_/CONTENTS.org); the release has s13q03c and no
# s13q04c/s13q05c.  The YAML binding reads both passages and
# ``mapping.food_acquired`` serves produced/inkind with NaN Expenditure.
_REVIEWED_SOURCES["Mali"] = {
    "2014-15": _roles(["2014-15/Data/EACIALI_p1.dta", "2014-15/Data/EACIALI_p2.dta"],
                      "13", {"produced": "s13q04a", "inkind": "s13q05a"},
                      "2014-15/_/mapping.py::food_acquired"),
    **_REVIEWED_SOURCES["Mali"],
}

# Nigeria GHS-Panel (GH #828, R6), one cell per served round. W1-W4 use
# PP section 7B and PH section 10B. W5 uses PP 6B and PH 5B (GH #2000).
# Own production and "gifts and other sources" are quantity questions
# (W1 q5a/q6a, W2-W4 q6a/q7a, W5 q4/q5). The money field is q4 (W1-W3),
# q10 (W4) or q8 (W5), the last two on the most recent purchase within
# 30 days. Only purchases have an amount. ``nigeria.food_acquired_for_wave`` serves
# produced/inkind with NaN Expenditure.  Questionnaire read (one NAIRA
# column): W3-W5, both rounds.  W1 (no food-module text extracted) and
# W2 (the PDF text layer is font-encoded) rest on the release: the CSVs have
# no value column for either role, and the Stata labels are quoted in
# CONTENTS.org.
_NIGERIA_PRODUCER = "_/nigeria.py::food_acquired_for_wave"
_NIGERIA_ROUNDS = (
    ("2010Q3", "2010-11/Data/sect7b_plantingw1.csv", "7B", "s7bq5a", "s7bq6a"),
    ("2011Q1", "2010-11/Data/sect10b_harvestw1.csv", "10B", "s10bq5a", "s10bq6a"),
    ("2012Q3", "2012-13/Data/sect7b_plantingw2.csv", "7B", "s7bq6a", "s7bq7a"),
    ("2013Q1", "2012-13/Data/sect10b_harvestw2.csv", "10B", "s10bq6a", "s10bq7a"),
    ("2015Q3", "2015-16/Data/sect7b_plantingw3.csv", "7B", "s7bq6a", "s7bq7a"),
    ("2016Q1", "2015-16/Data/sect10b_harvestw3.csv", "10B", "s10bq6a", "s10bq7a"),
    ("2018Q3", "2018-19/Data/sect7b_plantingw4.csv", "7B", "s7bq6a", "s7bq7a"),
    ("2019Q1", "2018-19/Data/sect10b_harvestw4.csv", "10B", "s10bq6a", "s10bq7a"),
    ("2023Q3", "2023-24/Data/Post Planting Wave 5/Household/sect6b_plantingw5.dta",
     "6B", "s6bq4", "s6bq5"),
    ("2024Q1", "2023-24/Data/Post Harvest Wave 5/Household/sect5b_harvestw5.dta",
     "5B", "s5bq4", "s5bq5"),
)
_REVIEWED_SOURCES["Nigeria"] = {
    t: _roles(file, section, {"produced": own, "inkind": gift}, _NIGERIA_PRODUCER,
              "not_asked" if file.startswith(("2015-16/", "2018-19/", "2023-24/"))
              else "no_released_value_field")
    for t, file, section, own, gift in _NIGERIA_ROUNDS
}

# Tanzania NPS (GH #828, R6).  Section J1 asks own production and "gifts
# and other sources" as quantity + unit; the one money field, "How much did
# you spend?", is on purchases.  ``tanzania.food_acquired_to_canonical``
# serves produced/inkind with NaN Expenditure.  The four 2008-15 rounds are
# one released file (the UPD ``round`` column).  Own production is
# "not_asked": the C4 review recorded in Tanzania/_/CONTENTS.org (GH #846)
# finds a quantity/unit pair without a money response in all six waves'
# household food modules.  Gifts were not part of that review, so only the
# release labels stand behind them.  2020-21 serves both of its forms
# (GH #1972): the standard J1 (``hh_sec_j1.dta``, 419 households) and the
# alternate J1A (``hh_sec_ja1.dta``, 4,290), whose Q5 / Q6 are the same
# quantity-and-unit questions under ``hh_ja`` names and whose one money field
# is ``hh_ja04``, on purchases.  The J1A pages were read (questionnaire PDF
# 39-42), so own production is "not_asked" there too; gifts again rest on
# the release labels.  Section, file and field are listed per form.
_TANZANIA_PRODUCER = "_/tanzania.py::food_acquired_to_canonical"
_TANZANIA_VQ = {"produced": "not_asked", "inkind": "no_released_value_field"}
_UPD_J1 = {"produced": "hj_06_2", "inkind": "hj_07_2"}
_NPS_J1 = {"produced": "hh_j05_2", "inkind": "hh_j06_2"}
_REVIEWED_SOURCES["Tanzania"] = {
    **{t: _roles("2008-15/Data/upd4_hh_j1.dta", "J1", _UPD_J1,
                 _TANZANIA_PRODUCER, _TANZANIA_VQ)
       for t in ("2008-09", "2010-11", "2012-13", "2014-15")},
    "2019-20": _roles("2019-20/Data/HH_SEC_J1.dta", "J1", _NPS_J1,
                      _TANZANIA_PRODUCER, _TANZANIA_VQ),
    "2020-21": _roles(["2020-21/Data/hh_sec_j1.dta", "2020-21/Data/hh_sec_ja1.dta"],
                      ["J1", "J1A"],
                      {"produced": ["hh_j05_2", "hh_ja05_2"],
                       "inkind": ["hh_j06_2", "hh_ja06_2"]},
                      _TANZANIA_PRODUCER, _TANZANIA_VQ),
}

# Non-ISA EHCVM (GH #828, R6): Senegal, Benin, Togo, Guinea-Bissau and
# CotedIvoire (EHCVM-1 and EHCVM-2).  Section 7B asks total 7-day
# consumption (7B.03), own production (7B.04, ``s07bq04``) and gifts /
# other sources (7B.05, ``s07bq05``) as quantity only; the sole money
# column is (7B.08) last purchase value (``s07bq08``, MONTANT FCFA /
# FRANCOS CFA).  Each wave's ``mapping.py::food_acquired`` wraps
# ``ehcvm.food_acquired_ehcvm`` (or ``food_acquired_with_unit_weights``)
# and serves ``produced`` and ``inkind`` with NaN Expenditure (GH #876).
# The #2760 review cites a household questionnaire for each wave as
# evidence for ``"not_asked"``. EHCVM-1 Excel workbooks (``S7b_Conso_Al``, rows 5-6
# and 17: ``sen_ehcvm1_qnr_household_excel_vague1.xls``,
# ``ben_ehcvm1_qnr_household_excel_vague1.xls``,
# ``tgo_ehcvm1_qnr_household_excel_vague1.xls``,
# ``gnb_ehcvm1_qnr_household_excel_vague1.xlsx``,
# ``CIV-EHCVM1-QNR-MEN-EXCEL-VAGUE1.xlsx``) and EHCVM-2 PDFs
# (``sen_ehcvm2_qnr_men_excel_vague1.pdf`` PDF p. 36 (printed 35),
# ``ben_ehcvm2_qnr_men_excel_vague1.pdf`` PDF p. 43 (7B heading per recall.yml),
# ``tgo_ehcvm2_qnr_men_excel_vague1.pdf`` p. 37,
# ``gnb_ehcvm2_qnr_men_excel_vague1.pdf`` p. 35,
# ``civ_ehcvm2_qnr_men_excel_vague1.pdf`` and ``_vague2.pdf`` p. 38).
# Wave-specific paths and scope notes: Senegal 2018-19's
# ``food_acquired.py`` is dead code (YAML + ``mapping.py`` is live);
# Togo 2018 binds ``2018/Data1/`` rather than ``Data/``; CotedIvoire
# 2018-19 binds ``2018-19/Data/Menage/s07b_me_CIV2018.dta``; CotedIvoire
# 1985-89 CILSS waves declare no ``food_acquired`` and are outside EHCVM
# Section 7B.  CotedIvoire 2021-22 withholds H outlier-replaced rows with
# NaN Quantity (GH #1697), which ``_count_coverage`` keeps in
# ``acquisition_rows`` without counting as ``observed_missing_input``;
# Guinea-Bissau 2021-22's ``s='other'`` rounded-to-zero rows carry NaN
# Quantity and sit outside the reviewed roles.
_NONISA_EHCVM_SOURCES = {
    "Senegal": {
        "2018-19": "2018-19/Data/s07b_me_sen2018.dta",
        "2021-22": "2021-22/Data/s07b_me_sen2021.dta",
    },
    "Benin": {
        "2018-19": "2018-19/Data/s07b_me_ben2018.dta",
        "2021-22": "2021-22/Data/s07b_me_ben2021.dta",
    },
    "Togo": {
        "2018": "2018/Data1/s07b_me_tgo2018.dta",
        "2021-22": "2021-22/Data/s07b_me_tgo2021.dta",
    },
    "Guinea-Bissau": {
        "2018-19": "2018-19/Data/s07b_me_gnb2018.dta",
        "2021-22": "2021-22/Data/s07b_me_gnb2021.dta",
    },
    "CotedIvoire": {
        "2018-19": "2018-19/Data/Menage/s07b_me_CIV2018.dta",
        "2021-22": "2021-22/Data/s07b_me_civ2021.dta",
    },
}
_REVIEWED_SOURCES.update({
    country: {
        wave: _roles(file, "7B", _QUANTITY_FIELDS,
                     f"{wave}/_/mapping.py::food_acquired")
        for wave, file in files.items()
    }
    for country, files in _NONISA_EHCVM_SOURCES.items()
})

def _reviewed_sources(country, waves):
    reviewed = _REVIEWED_SOURCES.get(country.name)
    if not reviewed or country.assume_cache_fresh:
        return {}
    # Alternate instrument/builder configs and unchecked parquets cannot
    # inherit this provenance merely by using the same country/wave name.
    shipped = Path(__file__).resolve().parent / "countries" / country.name
    if country.file_path.resolve() != shipped:
        return {}
    return reviewed if waves is None else {
        wave: roles for wave, roles in reviewed.items() if wave in waves
    }


def _purchase_counts(original, valued=None):
    """Count served purchase evidence before aggregation, by acquisition wave.

    Use positions throughout. A repeated purchase key can carry one payment
    and one gap. A payment with no measurement still establishes a buyer.
    Never interpret the absence of a purchase row as an amount of zero.

    *valued* is ``food_acquired_valued``'s frame, positionally aligned to
    *original*.  When it ran a purchase-gap rung (GH #2147), each wave also
    gets an ``after_valuation`` block; every input field is unchanged.
    """
    if not {"t", "i", "s"}.issubset(original.index.names):
        return {}
    roles = original.index.get_level_values("s")
    waves = original.index.get_level_values("t")
    # Work with level codes. get_level_values can convert exact integer
    # identities to float when the MultiIndex also contains a missing ID.
    axis = original.index.names.index("i")
    ids = original.index.codes[axis]
    names = original.index.levels[axis]
    blank_ids = np.fromiter((isinstance(i, str) and not i.strip() for i in names),
                            dtype=bool, count=len(names))
    if blank_ids.any():
        ids = np.where(np.append(blank_ids, False)[ids], -1, ids)
    purchase = roles.isin(["purchased"])
    currency = np.zeros(len(roles), dtype=bool)
    if "u" in original.index.names:
        # Decode each distinct label once. A null code (-1) is not Value.
        unit = original.index.names.index("u")
        flags = _is_currency_denominated(original.index.levels[unit].astype(str).str.strip())
        currency = np.append(flags, False)[original.index.codes[unit]]
    gap_run = (valued is not None and "valuation_purchase_gaps" in valued.attrs
               and "valuation_level" in valued.columns)
    if gap_run:
        from .derivations import _key_counts
        gap_filled = (valued["ValuationSource"].to_numpy(dtype=object)
                      == "purchase_gap_median")
        gap_level = valued["valuation_level"].to_numpy(dtype=object, na_value=None)
        gap_amount = pd.to_numeric(valued["Expenditure"], errors="coerce").to_numpy(
            dtype=float, na_value=np.nan)
        gap_levels = list(valued.attrs["valuation_purchase_gaps"]["levels"])
        # Ruling R11: gaps left blank because Site Q flags their quantity,
        # in either tail, and gaps in a unit recorded only as "other" (issue
        # 2457).  Counted here as well, per reason, so Feature keeps them.
        from .transformations import PURCHASE_GAP_WITHHELD, VALUATION_CATCH_ALL
        reasons = (valued["valuation_withheld"].to_numpy(dtype=object, na_value=None)
                   if "valuation_withheld" in valued.columns
                   else np.full(len(valued), None, dtype=object))
    out = {}
    for wave, pos in pd.Series(waves).groupby(
            waves, observed=True, sort=False, dropna=False).indices.items():
        buyers = pos[purchase[pos]]
        bills = original["Expenditure"].iloc[buyers]
        blank = bills.isna().to_numpy()
        zeros = bills.eq(0).fillna(False).to_numpy(dtype=bool)
        amount = pd.to_numeric(bills, errors="coerce").to_numpy(dtype=float, na_value=np.nan)
        paid = np.isfinite(amount) & (amount > 0)
        monetary = currency[buyers]
        positive = np.zeros(len(bills), dtype=bool)
        if "Quantity" in original:
            q = pd.to_numeric(original["Quantity"].iloc[buyers], errors="coerce").to_numpy(
                dtype=float, na_value=np.nan)
            positive = np.isfinite(q) & (q > 0) & ~monetary
        gap = positive & (blank | zeros)

        # Factorize locally. Integer codes make this independent of the
        # spelling and dtype of the household key. Never export any IDs.
        scoped = ids.take(pos)
        identified = scoped >= 0
        household = np.full(len(pos), -1, dtype=np.intp)
        household[identified], observed = pd.factorize(scoped[identified], sort=False)
        purchased = household[purchase[pos]]
        known = purchased >= 0

        def seen(mask):
            return np.bincount(purchased[mask & known], minlength=len(observed)) > 0

        with_rows, with_money, with_gaps = seen(known), seen(paid), seen(gap)
        provenance = {}
        if gap.any() and "Derivation" in original:
            from .derivations import _key_counts
            provenance = _key_counts(original["Derivation"].iloc[buyers[gap]].to_frame())
        out[wave] = {
            "acquisition_rows": len(bills),
            "input_blank": int(blank.sum()),
            "input_zero": int(zeros.sum()),
            "positive_payments": int(paid.sum()),
            "value_only": int(monetary.sum()),
            "positive_quantity": int(positive.sum()),
            "positive_quantity_blank": int((positive & blank).sum()),
            "positive_quantity_zero": int((positive & zeros).sum()),
            "paid_without_positive_quantity": int((paid & ~positive & ~monetary).sum()),
            "households_with_purchases": int(with_rows.sum()),
            "households_without_purchase_rows": int((~with_rows).sum()),
            "households_with_payment": int(with_money.sum()),
            "households_with_purchases_and_no_payment": int((with_rows & ~with_money).sum()),
            "households_with_payment_and_gap": int((with_money & with_gaps).sum()),
            "households_with_gap_and_no_payment": int((with_gaps & ~with_money).sum()),
            "unidentified_household_rows": int((~known).sum()),
            "gap_derivations": provenance,
        }
        if gap_run:
            filled = gap_filled[buyers]
            remaining = gap & ~filled
            with_remaining = seen(remaining)
            out[wave]["after_valuation"] = {
                "filled": int(filled.sum()),
                "filled_from_zero": int((filled & zeros).sum()),
                "filled_amount": float(np.nansum(np.where(filled, gap_amount[buyers], np.nan))),
                "filled_by_level": {
                    lvl: int((filled & (gap_level[buyers] == lvl)).sum()) for lvl in gap_levels},
                "filled_amount_by_level": {
                    lvl: float(np.nansum(np.where(filled & (gap_level[buyers] == lvl),
                                                  gap_amount[buyers], np.nan)))
                    for lvl in gap_levels},
                "filled_by_key": (_key_counts(original["Derivation"].iloc[buyers[filled]].to_frame())
                                  if filled.any() and "Derivation" in original else {}),
                "remaining_gaps": int(remaining.sum()),
                **{"withheld_" + r: int((gap & (reasons[buyers] == r)).sum())
                   for r in (*PURCHASE_GAP_WITHHELD.values(), VALUATION_CATCH_ALL)},
                "households_with_payment_and_gap": int((with_money & with_remaining).sum()),
                "households_completed": int((with_money & with_gaps & ~with_remaining).sum()),
                "households_with_gap_and_no_payment": int((with_remaining & ~with_money).sum()),
            }
    return out


def _observe_expenditure(original, valued, sources):
    """Collect both reports while the original unit-level amounts still exist."""
    coverage = _count_coverage(original, valued, sources) if sources else {}
    for wave, counts in _purchase_counts(original, valued).items():
        coverage.setdefault(wave, {})["purchases"] = counts
    return coverage


def _count_coverage(original, valued, sources):
    """Tally the actual transform inputs at acquisition grain, positionally."""
    grain = {"t", "i", "j", "u", "s"}
    if not grain.issubset(original.index.names) or "Quantity" not in original:
        return {}
    t = original.index.get_level_values("t")
    s = original.index.get_level_values("s")
    # Ruling Q-2084r: own_price / median_price leave a candidate blank when
    # Site Q flags its own quantity.  Counted per tail, only when one of
    # those rungs ran, so every other call returns the record it did.
    held = None
    if valued is not None and "valuation_withheld_candidates" in valued.attrs:
        from .transformations import PURCHASE_GAP_WITHHELD
        held = valued["valuation_withheld"].to_numpy(dtype=object, na_value=None)
    reviewed_roles = {role for cell in sources.values() for role in cell}
    seen = set(t[s.isin(("purchased", *sorted(reviewed_roles)))].unique())
    counts = {}
    for wave, cell in sources.items():
        if wave not in seen:
            continue
        in_wave = t.isin([wave])
        roles = {}
        for role, source in cell.items():
            rows = in_wave & s.isin([role])
            value = original["Expenditure"].iloc[rows]
            zero = value.eq(0).fillna(False).to_numpy(dtype=bool)
            missing = value.isna().to_numpy()
            quantity = pd.to_numeric(original["Quantity"].iloc[rows], errors="coerce").to_numpy(
                dtype=float, na_value=np.nan)
            # A known quantity can lack a unit and still need a value.
            # Separate the currency marker using the same rule as #1984.
            units = value.index.get_level_values("u").astype(str).str.strip()
            observed_missing = (np.isfinite(quantity) & (quantity > 0)
                                & ~_is_currency_denominated(units) & missing)
            remaining = observed_missing
            imputed = np.zeros(len(value), dtype=bool)
            if valued is not None:
                priced = valued.iloc[rows]
                remaining = observed_missing & priced["Expenditure"].isna().to_numpy()
                imputed = (priced["Expenditure"].notna()
                           & priced["ValuationSource"].isin(VALUATION_RUNGS)).to_numpy()
            roles[role] = {
                # A fresh copy: callers own the attrs, the registry is shared.
                "source": {k: (list(v) if isinstance(v, list) else v)
                           for k, v in source.items()},
                "acquisition_rows": len(value),
                "input_value_present": int((~missing).sum()),
                "input_zero": int(zero.sum()),
                "observed_missing_input": int(observed_missing.sum()),
                "imputed": int(imputed.sum()),
                "imputed_from_input_zero": int((imputed & zero).sum()),
                "remaining_unvalued": int(remaining.sum()),
            }
            if held is not None:
                # Rows of the role the rule left blank; a blank one is also
                # in remaining_unvalued, and an input zero is not.
                roles[role].update({
                    "withheld_" + r: int((held[rows] == r).sum())
                    for r in PURCHASE_GAP_WITHHELD.values()})
        counts[wave] = {"roles": roles}
    return counts


# Use a private, one-shot, owner-bound slot. In Feature the counts must not
# enter per-country attrs before concat: their disagreement could destroy
# unrelated attrs that otherwise agree. No row data crosses this handoff.
_FEATURE_COVERAGE = ContextVar("_FEATURE_COVERAGE", default=None)


@contextmanager
def _coverage_handoff(owner):
    if owner is None:
        yield None
        return
    slot = {"owner": owner, "claimed": False}
    token = _FEATURE_COVERAGE.set(slot)
    try:
        yield slot
    finally:
        slot.pop("owner")  # A copied context cannot claim a retired slot.
        _FEATURE_COVERAGE.reset(token)


def _claim_coverage_handoff(owner):
    slot = _FEATURE_COVERAGE.get()
    if slot is not None and slot.get("owner") is owner and not slot["claimed"]:
        slot["claimed"] = True
        return slot
    return None


def _result_coverage(result, counts, *, excluded=()):
    """Describe finished output, without interpreting absent rows as rejected."""
    if not counts or "t" not in result.index.names:
        return {}
    represented = set(result.index.get_level_values("t").unique())
    return {
        wave: {**record, "result": "served" if wave in represented else "no_expenditure_rows"}
        for wave, record in counts.items() if wave not in excluded
    }


def _attach_coverage(result, coverage, *, stacklevel=3):
    # Same acceptance and period filtering, separate public contracts.
    # Only gaps in reviewed roles can trigger the #828 warning and attr.
    purchases = {}
    reviewed = {}
    for country, waves in coverage.items():
        for wave, cell in waves.items():
            if "purchases" in cell:
                purchases.setdefault(country, {})[wave] = {
                    "result": cell["result"], "roles": {"purchased": cell["purchases"]}}
            if "roles" in cell:
                reviewed.setdefault(country, {})[wave] = {
                    "result": cell["result"], "roles": cell["roles"]}
    if purchases:
        result.attrs[PURCHASE_ATTRS_KEY] = purchases
    if reviewed:
        gaps = [
            f"{country} {wave} {role}: {record['remaining_unvalued']}"
            for country, waves in reviewed.items()
            for wave, cell in waves.items()
            for role, record in cell["roles"].items()
            if record["remaining_unvalued"]
        ]
        if gaps:
            result.attrs[ATTRS_KEY] = reviewed
            warnings.warn(
                "food_expenditures(basis='total') has observed acquisitions still "
                "without expenditure value (" + ", ".join(gaps) + "). "
                f"Available values are unchanged. See df.attrs[{ATTRS_KEY!r}].",
                FoodExpenditureCoverageWarning, stacklevel=stacklevel,
            )
    return result


# ---------------------------------------------------------------------------
# GH #2147: the purchase-gap valuation's registry record and its inputs.
# ---------------------------------------------------------------------------

#: The framework registry key of the purchase-gap rung
#: (``lsms_library/derivations.yml``, ruling R9 (a)).
PURCHASE_GAP_KEY = "::food_expenditures::purchase-gap-median"

# The fills of the latest call that ran the rung, one frame per
# ``(country, t)``.  A wave's fills depend only on that wave (``t`` is in
# every cell key), so a later call covering the wave replaces its frame
# rather than appending a copy.
_PURCHASE_GAP_FILLS: dict[tuple[str, str], pd.DataFrame] = {}

_FILL_COLUMNS = ("country", "t", "v", "i", "j", "u", "s", "Quantity", "Expenditure",
                 "valuation_price", "valuation_level", "valuation_households",
                 "Derivation")


def _file_purchase_gap_fills(country, original, valued):
    """Record each row the purchase-gap rung filled, for :func:`purchase_gap_inputs`."""
    if valued is None or "valuation_purchase_gaps" not in valued.attrs:
        return 0
    filled = (valued["ValuationSource"].to_numpy(dtype=object) == "purchase_gap_median")
    pos = np.flatnonzero(filled)
    idx = original.index
    frame = {"country": [country] * len(pos)}
    for name in ("t", "v", "i", "j", "u", "s"):
        if name in (idx.names or []):
            frame[name] = idx.get_level_values(name)[pos]
        elif name in original.columns:
            frame[name] = original[name].iloc[pos].to_numpy()
        else:
            frame[name] = [pd.NA] * len(pos)
    frame["Quantity"] = pd.to_numeric(original["Quantity"].iloc[pos], errors="coerce").to_numpy()
    for col in ("Expenditure", "valuation_price", "valuation_level", "valuation_households"):
        frame[col] = valued[col].iloc[pos].to_numpy()
    frame["Derivation"] = (original["Derivation"].iloc[pos].to_numpy()
                           if "Derivation" in original.columns else [pd.NA] * len(pos))
    fills = pd.DataFrame(frame, columns=list(_FILL_COLUMNS))
    waves = (idx.get_level_values("t") if "t" in (idx.names or []) else pd.Index([]))
    for wave in pd.unique(np.asarray(waves, dtype=object)):
        _PURCHASE_GAP_FILLS[(country, str(wave))] = (
            fills[fills["t"].astype(str) == str(wave)].reset_index(drop=True))
    return int(filled.sum())


def purchase_gap_inputs(wave=None) -> pd.DataFrame:
    """``inputs`` callable of ``::food_expenditures::purchase-gap-median``.

    One row per purchased acquisition the rung filled, in the latest call
    of this process that ran it for each country and wave -- every country,
    since the entry is a framework one and the callable takes no country,
    so filter on the ``country`` column.  *wave* (``derivation_inputs(...,
    wave=...)``) keeps the rows of that wave only; without it, every wave.
    The frame holds the served keys
    ``(t, v, i, j, u, s)``, the quantity, the filled amount, the unit price,
    the serving rung (``valuation_level``), the number of OTHER households in
    the serving cell, and the ``Derivation`` keys the row carried.  The
    donors are the purchased ``food_acquired`` rows of the same ``(t, j, u)``
    in the serving rung's geography (``v``, or the cluster's ``District`` /
    ``Region`` in ``cluster_features``, or the whole wave), with a positive
    amount, a positive quantity and an identified unit, minus the rows of
    the recipient's own household, the rows whose quantity Site Q flags in
    either tail, and the rows a non-donor key marks
    (``transformations.PURCHASE_GAP_DONOR_CLASSES``).  Call this after
    ``food_expenditures(valuation='purchase_gap_median')``; it is empty
    before.  Household ids are the SERVED ids, already walked, so the frame
    is flagged ``id_converted`` and keeps ``i`` out of its index.

    Amounts are for the recorded period, before any ``period='year'``
    conversion.  After such a call they are therefore smaller than the yearly
    ``Filled_*`` columns of the served table.  They stay as recorded because
    this frame shows how each row was filled, and only the recorded amount is
    the row's quantity times the donors' median price.
    """
    frames = [f for (_, w), f in sorted(_PURCHASE_GAP_FILLS.items())
              if wave is None or str(w) == str(wave)]
    out = (pd.concat(frames, ignore_index=True) if frames
           else pd.DataFrame(columns=list(_FILL_COLUMNS)))
    out.attrs["id_converted"] = True
    return out


def _derivation_summary(frame, country):
    """A copy of *frame*'s ``attrs['derivations'][country]``, or ``None``."""
    from .derivations import ATTRS_KEY as DERIVATIONS_KEY
    record = frame.attrs.get(DERIVATIONS_KEY) if hasattr(frame, "attrs") else None
    summary = record.get(country) if isinstance(record, dict) else None
    return dict(summary) if isinstance(summary, dict) else None


def _unlist_purchase_gap_entry(df, country, prior):
    """Undo the derivations attach's ``rows: 0`` listing of the purchase-gap entry.

    Called by ``Country._finalize_result`` right after the attach, on every
    ``food_expenditures`` frame, with *prior* the frame's
    ``attrs['derivations']`` before the attach.  The attach lists every
    registered entry for the table, so it lists this framework entry at
    ``rows: 0`` everywhere; and it REPLACES the country's summary whenever it
    has anything to say.  Without the entry it would have had nothing to say
    on a frame that carries no ``Derivation`` keys and left *prior* in place.
    So: drop the entry; keep what remains if anything does; otherwise put
    *prior* back.  The result is the attach's result as it was before the
    entry existed, on every route (GH #2147 review, finding 3: Mali 2017-18
    and EthiopiaRHS's last wave, whose 0-row frames are served by the
    proven-empty route and never reached the settle below).  The record is
    stated, on a call that ran the rung, by
    :func:`_settle_purchase_gap_derivation`.
    """
    from .derivations import ATTRS_KEY as DERIVATIONS_KEY
    record = df.attrs.get(DERIVATIONS_KEY)
    summary = record.get(country) if isinstance(record, dict) else None
    if not isinstance(summary, dict) or PURCHASE_GAP_KEY not in summary:
        return df
    rest = {k: v for k, v in summary.items() if k != PURCHASE_GAP_KEY}
    if rest:
        merged = dict(record)
        merged[country] = rest
        df.attrs[DERIVATIONS_KEY] = merged
    elif prior is None:
        df.attrs.pop(DERIVATIONS_KEY, None)
    else:
        df.attrs[DERIVATIONS_KEY] = prior
    return df


def _settle_purchase_gap_derivation(result, country, filled, prior=None):
    """State the purchase-gap record on a served ``food_expenditures`` frame.

    ``_finalize_result`` no longer leaves this framework entry listed
    (:func:`_unlist_purchase_gap_entry`), so a frame arrives here with the
    summary it would have had without the entry; any listing of it that
    remains is removed all the same.  Where nothing remains, *prior* (the
    summary the frame carried in from ``food_acquired``, captured before the
    finalize) is restored.  The entry is added back only on a call that ran
    the rung, with ``rows`` the acquisition rows filled.  A call that did not
    run it gets the ``attrs`` it got before the entry existed.
    """
    from .derivations import ATTRS_KEY as DERIVATIONS_KEY
    record = result.attrs.get(DERIVATIONS_KEY)
    current = dict(record.get(country) or {}) if isinstance(record, dict) else {}
    current.pop(PURCHASE_GAP_KEY, None)
    summary = current if current else dict(prior or {})
    summary.pop(PURCHASE_GAP_KEY, None)
    if filled is not None:
        from .derivations import framework_records
        summary[PURCHASE_GAP_KEY] = {
            "rows": int(filled),
            "columns": list(framework_records()[PURCHASE_GAP_KEY].columns),
            "in": "food_expenditures"}
    merged = dict(record) if isinstance(record, dict) else {}
    if summary:
        merged[country] = summary
    else:
        merged.pop(country, None)
    if merged:
        result.attrs[DERIVATIONS_KEY] = merged
    else:
        result.attrs.pop(DERIVATIONS_KEY, None)
    return result


def _scale_purchase_gap_fills(result, country):
    """Apply ``to_period``'s per-wave factor to the ``Filled_*`` columns.

    ``recall.to_period`` rescales one flow column per table, ``Expenditure``;
    the filled amounts are parts of it and take the same factor, read back
    from the period record it attaches.
    """
    from .recall import PERIOD_ATTRS_KEY
    from .transformations import PURCHASE_GAP_FILL_PREFIX
    cols = [c for c in result.columns if str(c).startswith(PURCHASE_GAP_FILL_PREFIX)]
    if not cols:
        return result
    record = (result.attrs.get(PERIOD_ATTRS_KEY) or {}).get(country) or {}
    factors = {w: r["factor"] for w, r in (record.get("waves") or {}).items()}
    t = result.index.get_level_values("t").astype(str)
    factor = pd.Series(t).map(factors).to_numpy(dtype=float)
    attrs = dict(result.attrs)
    result = result.copy()
    for col in cols:
        result[col] = result[col].to_numpy(dtype=float) * factor
    result.attrs = attrs
    return result


def _settle_purchase_gap_slice(sliced, original_attrs, country, waves):
    """``Feature``'s ``period=`` wave-grain degrade (GH #851) on a slice.

    The degrade converts a slice of the unconverted result with
    ``recall.to_period``, which scales ``Expenditure`` only, and re-attaches
    the derivations summary, which lists the purchase-gap entry at
    ``rows: 0``.  Scale the ``Filled_*`` columns by the same factors, then
    state the record as the ``Country`` path does: removed when the call did
    not run the rung, else the fills in the slice's waves.
    """
    from .derivations import ATTRS_KEY as DERIVATIONS_KEY
    record = (original_attrs.get(DERIVATIONS_KEY) or {}) if isinstance(original_attrs, dict) else {}
    prior = (record.get(country) or {}) if isinstance(record, dict) else {}
    ran = PURCHASE_GAP_KEY in prior
    filled = (sum(len(_PURCHASE_GAP_FILLS.get((country, str(w)), ())) for w in waves)
              if ran else None)
    return _settle_purchase_gap_derivation(
        _scale_purchase_gap_fills(sliced, country), country, filled, prior=prior)
