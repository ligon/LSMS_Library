"""Site Q's messages name no row unless ``LSMS_QUANTITY_DETAIL=1`` (GH #2354).

Invented households, plots, crops and amounts are put in front of every screen.
None may reach a warning, an error, a log or a traceback by default, while the
warning class, the wave, the counts, the strict decision, the served frame and
``quantity_reports()`` stay as they are with detail on.
"""
import json
import os
import re
import subprocess
import sys
import traceback
import warnings
from pathlib import Path

import pandas as pd
import pytest
import yaml
from pandas.testing import assert_frame_equal

from lsms_library import comparable_sets as CS
from lsms_library import quantity_audit as Q
from tests import test_comparable_set_kinds as kinds
from tests import test_gh1559_survey_kg_price_screen as survey_kg
from tests import test_gh1755_reported_kg_factor_price_screen as reported_kg

REPO = Path(__file__).resolve().parents[1]
DETAIL, STRICT = "LSMS_QUANTITY_DETAIL", "LSMS_QUANTITY_STRICT"
HOUSEHOLD, PLOT, CROP = "markerhousehold", "markerplot", "markercrop"
HIGH, LOW = 7654321.0, 0.0007654321
#: Every way an invented key or amount could be printed.
MARKERS = ("marker", "7654321", "7,654,321", "7.654", "7.65", "765432", "765.4")


@pytest.fixture(autouse=True)
def _clean(monkeypatch, tmp_path):
    for name in (DETAIL, STRICT):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(CS, "countries_root", lambda: tmp_path)
    folder = tmp_path / "Testland" / "_"
    folder.mkdir(parents=True)
    (folder / CS.REGISTRY_FILE).write_text(yaml.safe_dump(
        {kinds.SALE: [kinds.SALE_SET], kinds.VALUE: [kinds.VALUE_SET],
         kinds.USE: [kinds.PEST_SET]}))
    Q._clear_quantity_reports()
    CS._registry.cache_clear()
    yield
    Q._clear_quantity_reports()
    CS._registry.cache_clear()


def _spread(column, value, *, u="Kg", ordinary=3.0):
    rows = [{"t": "2020", "i": f"h{k}", "plot_id": "1", "j": "Maize", "u": u,
             column: ordinary} for k in range(40)]
    rows.append({"t": "2020", "i": HOUSEHOLD, "plot_id": PLOT, "j": "Maize", "u": u,
                 column: value})
    return pd.DataFrame(rows).set_index(["t", "i", "plot_id", "j", "u"])


def _survey_kg(kg=HIGH):
    odd = survey_kg._row(HOUSEHOLD, "Tiya", t="2020", q=1.0, kg=kg, plot=PLOT)
    return survey_kg._frame(survey_kg._market("2020") + survey_kg._harvests("2020", extra=[odd]))


def _reported_kg():
    odd = reported_kg._row(HOUSEHOLD, "Tiya", t="2020", q=1.0, factor=HIGH, plot=PLOT)
    return reported_kg._frame(
        reported_kg._market("2020") + reported_kg._harvests(t="2020", extra=[odd]))


def _uneven():
    rows = [{"t": "2020", "i": HOUSEHOLD, "plot_id": PLOT, "j": crop, "season": "A",
             "planting_obs": crop, "PlotAreaPlanted": area}
            for crop, area in ((CROP, LOW), ("Maize", 1.0))]
    return pd.DataFrame(rows).set_index(["t", "i", "plot_id", "j", "season", "planting_obs"])


def _pair(**amounts):
    return kinds._crops([kinds._crop("h1"), kinds._crop(HOUSEHOLD, plot=PLOT, **amounts)])


#: ``{case: (table, frame, category, column, site)}``;
#: the first three are the distributional screens.
CASES = {
    "upper tail": ("food_acquired", lambda: _spread("Quantity", HIGH),
                   Q.QuantityImplausibleWarning, "Quantity", "built-table-quantity"),
    "lower tail": ("food_acquired", lambda: _spread("Quantity", LOW),
                   Q.QuantityImplausibleWarning, "Quantity", "built-table-quantity"),
    "price": ("food_prices", lambda: _spread("Price", HIGH),
              Q.QuantityImplausibleWarning, "Price", "built-table-quantity"),
    "survey kilograms": ("crop_production", _survey_kg, Q.SurveyKgPriceWarning,
                         "kg_survey", Q._SURVEY_KG_PRICE_SITE),
    "survey kilograms, low": ("crop_production", lambda: _survey_kg(LOW),
                              Q.SurveyKgPriceWarning, "kg_survey", Q._SURVEY_KG_PRICE_SITE),
    "reported factor": ("crop_production", _reported_kg, Q.ReportedKgFactorPriceWarning,
                        "KgFactor", Q._REPORTED_KG_FACTOR_PRICE_SITE),
    "sale above harvest": ("crop_production",
                           lambda: _pair(sold=HIGH, unit_sold="Kg", sale=1.0),
                           Q.SaleAboveHarvestWarning, "Quantity_sold", kinds.SALE),
    "sale value": ("crop_production", lambda: _pair(sale=HIGH),
                   Q.SaleValueAboveHarvestValueWarning, "Value_sold", kinds.VALUE),
    "purchase": ("plot_inputs",
                 lambda: kinds._inputs([kinds._input("h1"), kinds._input(HOUSEHOLD, bought=HIGH)]),
                 Q.PurchaseAboveUseWarning, "Quantity_purchased", kinds.USE),
    "uneven plot": ("plantings", _uneven, Q.UnevenPlotAreaWarning, "PlotAreaPlanted",
                    Q._UNEVEN_PLOT_AREA_SITE),
}

#: The rule each default message states, direction included.
_BAND = "above the 0.1-10x band around what the wave's crop sales imply"
RULES = {
    "upper tail": "more than 100x above the 90th percentile of comparable rows",
    "lower tail": "more than 100x below the 10th percentile of comparable rows",
    "price": "more than 100x above the 90th percentile of comparable rows",
    "survey kilograms": _BAND,
    "survey kilograms, low": _BAND.replace("above", "below", 1),
    "reported factor": _BAND,
    "sale above harvest": "above its row's 'Quantity'",
    "sale value": "above its row's 'Value_harvested'",
    "purchase": "above its row's 'Quantity'",
    "uneven plot": "that differs between the crops of the plot",
}


def _leaks(text):
    return [m for m in MARKERS if m in text]


def _run(case):
    """``([(class, text)], reports)`` of one ordinary call, whose frame must not change."""
    table, build, *_ = CASES[case]
    frame = build()
    before = frame.copy(deep=True)
    Q._clear_quantity_reports()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        served = Q.check_quantities(frame, country="Testland", table=table)
    assert served is frame
    assert_frame_equal(frame, before, check_exact=True)
    return [(w.category, str(w.message)) for w in caught], Q.quantity_reports()


@pytest.mark.parametrize("case", CASES)
def test_a_warning_names_the_field_and_the_count_but_no_row(case, monkeypatch):
    table, _, category, column, site = CASES[case]
    said, reports = _run(case)
    text, = [t for c, t in said if c is category and f"'{column}'" in t]
    report, = [r for r in reports if r.get("site") == site and r["column"] == column]
    assert not _leaks(" ".join(t for _, t in said))
    counted = "counted" in report
    judged = f" ({report['n_judged']:,} judged)" if "n_judged" in report and not counted else ""
    of = f"{report['n_judged']:,} plot(s)" if counted else f"{report['rows']:,} row(s)"
    assert text == (
        f"Testland/{table} 2020: 1 of {of}{judged} "
        f"report a '{column}' {RULES[case]}. "
        "NOTHING HAS BEEN CHANGED -- these rows are returned exactly as they are stored. "
        "A flag, not a verdict. This message names no row: in this process "
        f"quantity_reports(country='Testland', table='{table}') returns them, "
        "and LSMS_QUANTITY_DETAIL=1 adds examples here. "
        "Set LSMS_QUANTITY_STRICT=1 to make this fatal.")
    offender, = report["offenders"]
    assert offender["i"] == HOUSEHOLD
    for unit in {offender.get("u"), offender.get("unit_part")} - {None}:
        assert not re.search(rf"\b{re.escape(unit)}\b", text)      # a row's unit is a row's too

    monkeypatch.setenv(DETAIL, "1")
    detailed, same = _run(case)
    assert [c for c, _ in detailed] == [c for c, _ in said]
    assert same == reports
    assert HOUSEHOLD in " ".join(t for _, t in detailed)


@pytest.mark.parametrize("case", CASES)
def test_a_strict_error_and_its_traceback_name_no_row(case, monkeypatch):
    monkeypatch.setenv(STRICT, "1")
    table, build, *_ = CASES[case]
    said = {}
    for detail in ("", "1"):
        monkeypatch.setenv(DETAIL, detail)
        with pytest.raises(Q.QuantityImplausibleError) as error:
            Q.check_quantities(build(), country="Testland", table=table)
        said[detail] = "".join(traceback.format_exception(error.value))
        assert error.value.__cause__ is None and error.value.__context__ is None
    assert not _leaks(said[""])
    assert HOUSEHOLD in said["1"]
    assert any(o["i"] == HOUSEHOLD for r in Q.quantity_reports() for o in r["offenders"])


@pytest.mark.parametrize("value,shows", [
    ("", False), ("0", False), ("no", False), ("detail", False),
    ("1", True), ("True", True), ("yes", True)])
def test_only_an_explicit_yes_shows_rows(value, shows, monkeypatch):
    monkeypatch.setenv(DETAIL, value)
    said, _ = _run("upper tail")
    assert bool(_leaks(said[0][1])) == shows


@pytest.mark.parametrize("where,name,table", [
    (Q, "audit_quantities", "crop_production"),
    (Q, "audit_survey_kg_prices", "crop_production"),
    (Q, "audit_reported_kg_factor_prices", "crop_production"),
    (Q, "audit_uneven_plot_areas", "plantings"),
    (CS, "audit_comparable_sets", "crop_production")])
def test_a_screen_that_cannot_run_does_not_quote_the_cell(where, name, table, monkeypatch):
    def broken(*_a, **_k):
        raise ValueError(f"could not convert string to float: '{HOUSEHOLD}'")
    monkeypatch.setattr(where, name, broken)
    frame = _pair()

    def say():
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            Q.check_quantities(frame, country="Testland", table=table)
        return " ".join(str(w.message) for w in caught if "could not run" in str(w.message))

    assert "ValueError" in say() and not _leaks(say())
    # As errors, the failure must not come back as the warning's context.
    with warnings.catch_warnings(), pytest.raises(Q.QuantityImplausibleWarning) as error:
        warnings.simplefilter("error")
        Q.check_quantities(frame, country="Testland", table=table)
    assert not _leaks("".join(traceback.format_exception(error.value)))
    monkeypatch.setenv(DETAIL, "1")
    assert HOUSEHOLD in say()


# ---------------------------------------------------------------------------
# Whole calls, each in its own process: Country and Feature, cold with two wave
# workers and then warm, ordinary and strict.
# ---------------------------------------------------------------------------

NAME = "Markerland"          # the country is named in a message, so not a marker
_PROBE = """
import json, logging, os, sys, traceback, warnings
logging.captureWarnings(False)
import lsms_library as ll
from lsms_library import quantity_audit as Q
name, how, out = sys.argv[1:4]
warnings.simplefilter('always')
country = ll.Country(name, preload_panel_ids=False)
done = {}
for table in ('food_acquired', 'food_quantities', 'food_prices'):
    try:
        if how == 'Country':
            frame = getattr(country, table)()
        else:
            frame = ll.Feature(table)([name])
        done[table] = len(frame)
    except Exception as error:
        traceback.print_exc()
        done[table] = type(error).__name__
reports = Q.quantity_reports()
json.dump({'done': done, 'pid': str(os.getpid()), 'n': [[r['table'], r['wave'], r['n_implausible']] for r in reports],
           'held': sorted({str(o['i']) for r in reports for o in r['offenders']})}, open(out, 'w'))
"""
#: A wave hook runs where its wave is built, so here Site Q speaks in a worker.
_HOOK = """
import os
from pathlib import Path
from lsms_library.quantity_audit import check_quantities


def food_acquired(df):
    pids = Path(os.environ['LSMS_DATA_DIR']) / 'pids'
    pids.mkdir(parents=True, exist_ok=True)
    (pids / str(os.getpid())).touch()
    return check_quantities(df, country='Workerland', table='food_acquired')
"""


@pytest.fixture(scope="module")
def toy(tmp_path_factory):
    root = tmp_path_factory.mktemp("siteq")
    country = root / "countries" / NAME
    (country / "_").mkdir(parents=True)
    (country / "_" / "data_scheme.yml").write_text(
        f"Country: {NAME}\nWaves: ['2000', '2001']\nData Scheme:\n  food_acquired:\n"
        "    index: (t, i, j, u, s)\n    Quantity: float\n    Expenditure: float\n")
    for wave in ("2000", "2001"):
        (country / wave / "_").mkdir(parents=True)
        (country / wave / "Data").mkdir()
        (country / wave / "_" / "data_info.yml").write_text(
            "food_acquired:\n  file: ../Data/food.csv\n"
            "  idxvars: {i: hhid, j: item, u: unit, s: source}\n"
            "  myvars: {Quantity: qty, Expenditure: spent}\n")
        (country / wave / "_" / "mapping.py").write_text(_HOOK)
        rows = [dict(hhid=f"h{k}", item="Rice", unit="kg", source="purchased", qty=3.0,
                     spent=30.0) for k in range(40)]
        rows.append(dict(hhid=HOUSEHOLD, item="Rice", unit="kg", source="purchased",
                         qty=HIGH, spent=30.0))
        rows.append(dict(hhid=HOUSEHOLD + "2", item="Rice", unit="kg", source="purchased",
                         qty=1.0, spent=HIGH))
        pd.DataFrame(rows).to_csv(country / wave / "Data" / "food.csv", index=False)
    return root


def _probe(root, how, data, **env):
    out = root / f"{data}.json"
    clean = {k: v for k, v in os.environ.items()
             if not k.startswith("LSMS_") or k in ("LSMS_SKIP_AUTH",)}
    done = subprocess.run(
        [sys.executable, "-c", _PROBE, NAME, how, str(out)], cwd=root, text=True,
        capture_output=True, timeout=600,
        env=clean | {
            "LSMS_COUNTRIES_ROOT": str(root / "countries"), "LSMS_DATA_DIR": str(root / data),
            "LSMS_ISSUES_LOG": str(root / data / "issues.log"), "LSMS_BUILD_WORKERS": "2",
            "LSMS_ALLOW_INTREE_SOURCES": "1", "PYTHONPATH": str(REPO)} | env)
    assert done.returncode == 0, "the probe did not finish"
    log = root / data / "issues.log"
    return (done.stdout + done.stderr + (log.read_text() if log.exists() else ""),
            json.loads(out.read_text()))


@pytest.mark.parametrize("how", ["Country", "Feature"])
def test_whole_calls_in_fresh_processes_print_no_row(toy, how):
    cold, first = _probe(toy, how, f"{how}-ordinary")
    warm, second = _probe(toy, how, f"{how}-ordinary")
    detail, third = _probe(toy, how, f"{how}-ordinary", **{DETAIL: "1"})
    strict, fourth = _probe(toy, how, f"{how}-ordinary", **{STRICT: "1"})
    cold_strict, fifth = _probe(toy, how, f"{how}-strict", **{STRICT: "1"})
    said = {"cold": cold, "warm": warm, "strict": strict, "cold strict": cold_strict}
    leaks = {k: _leaks(text) for k, text in said.items()}
    assert not any(leaks.values()), leaks
    assert _leaks(detail)                       # the opt-in, and proof that this can fail
    for text in (cold, warm, detail):
        assert "QuantityImplausibleWarning" in text
    for text in (strict, cold_strict):
        assert "QuantityImplausibleError" in text
    assert "Workerland/food_acquired 2000: 1 of 42 row(s)" in cold
    assert "Workerland/food_acquired 2000: 1 of 42 row(s)" in cold_strict
    for data, parent in ((f"{how}-ordinary", first), (f"{how}-strict", fifth)):
        built = {p.name for p in (toy / data / "pids").iterdir()}
        assert built and parent["pid"] not in built
    for result in (first, second, third, fourth, fifth):
        result.pop("pid")
    assert first == second == third
    assert all(isinstance(n, int) and n > 0 for n in first["done"].values())
    assert {tuple(r) for r in first["n"]} >= {("food_acquired", "2000", 1),
                                              ("food_acquired", "2001", 1)}
    assert f"{NAME}/food_acquired 2000: 1 of 42 row(s)" in strict
    assert HOUSEHOLD in first["held"] and HOUSEHOLD in fourth["held"]
