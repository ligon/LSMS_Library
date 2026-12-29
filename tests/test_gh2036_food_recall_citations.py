"""Resolve food recall citations in the checkout, without opening survey files.

Text references use FILE [§ exact Org heading —] “distinctive quotation”.
Only whitespace may vary. For documents and labelled data we can check the
registration, including the name of the output, but not a page or label.
TestPromotion in test_recall_record.py checks the generated YAML separately.
"""
import csv
import re
from pathlib import Path

import pytest
import yaml

from lsms_library import Country


ROOT = Path(__file__).resolve().parents[1]
CSV = ROOT / ".coder/coverage/food_recall.csv"
COUNTRIES = Path("lsms_library/countries")
# Match *every* reference, even a second one in parentheses. A bare filename
# must not escape inspection. Some provider paths contain spaces and periods.
PROVIDER = r"pdf|xlsx?|docx|dta"
FILE = re.compile(
    rf"(?<![\w./-])(?:[\w./-]+/(?:Documentation|Data1?)/[^,;\n]+?\.(?:{PROVIDER})"
    rf"|[\w./-]+\.(?:org|md|py|ya?ml|{PROVIDER}))\b", re.I)
ANCHOR = re.compile(r"(?: § ([^“”]+?) —)? (“[^”]+”(?: and “[^”]+”)*)")


def _check_text(path, suffix):
    assert path.is_file(), f"missing text source {path}"
    match = ANCHOR.match(suffix)
    assert match, f"{path} needs an exact quotation, not a line number or bare path"
    assert not suffix[match.end():].startswith(" and “"), f"unfinished quotation for {path}"
    title, quotes = match.groups()
    text = path.read_text(encoding="utf-8")
    if title:
        headings = list(re.finditer(r"^\*+ (.+)$", text, re.M))
        positions = [i for i, h in enumerate(headings) if h[1] == title]
        assert len(positions) == 1, f"{path}: expected one heading {title!r}"
        i = positions[0]
        end = headings[i + 1].start() if i + 1 < len(headings) else len(text)
        text = text[headings[i].end():end]
    text = " ".join(text.split())
    for quote in re.findall("“([^”]+)”", quotes):
        count = text.count(" ".join(quote.split()))
        assert count == 1, f"{path}: {quote!r} occurs {count} times in the cited scope"


def _check_forms(country, wave, folder, evidence, forms):
    """Some *other* instruments also resolve in exactly the same directory."""
    if forms:
        assert re.search(r"\b(?:pp?\.\s*\d|sheet |Section |Q\d)", evidence, re.I), (
            "expected a page, sheet, section or question")
    for name in forms:
        if "ehcvm" in name:
            assert re.search(r"[-_](household|men)[-_]|^bfa_ehcvm2_vague", name), (
                f"expected household questionnaire: {name}")
        if "vague2" in name:
            assert name.replace("vague2", "vague1") in forms, f"unpaired form: {name}"
    if country == "Nigeria" and folder in {
        "2010-11", "2012-13", "2015-16", "2018-19", "2023-24"
    }:
        # W1 uses spelled-out filenames. Later forms identify PP or PH.
        planting = wave.endswith("Q3")
        visit = "pp" if planting else "ph"
        pp, ph = ("6B", "5B") if folder == "2023-24" else ("7B", "10B")
        assert re.search(rf"\bSECTION {pp if planting else ph}\b", evidence, re.I), (
            "wrong GHS section")
        if folder == "2010-11":
            expected = ("panel_household_questionnaire_final.pdf" if planting
                        else "ghs_panel_household_post_harvest_final.pdf")
            assert expected in forms, f"wrong GHS visit, expected {visit}"
        else:
            assert any(("household" in name or "_hh_" in name) and visit in name.split("_")
                       for name in forms), f"wrong GHS visit, expected {visit}"
    if country == "Tanzania" and "/consumed/" in evidence:
        # The phrase comes from this deleted comment. Pin the reviewed diff
        # without requiring CI to fetch Git history in a shallow checkout.
        assert ("https://github.com/ligon/LSMS_Library/commit/"
                "80a47c0f7ba693468327b13047a5ea65c5cace2e") in evidence
    if country == "Tanzania" and "nps_upq_questionnaire.pdf" in forms:
        # The union panel is followed by four different round-specific grids.
        panel = re.search(rf"\({wave}\) ([KJ]1) is (\d+)-(\d+)", evidence)
        assert panel, f"wrong UPQ panel for {wave}"
        assert f"pp. {panel[2]}–{panel[3]}, {panel[1]}" in evidence, "wrong UPQ pages"
    if country == "Tanzania" and wave == "2020-21":
        assert re.search(r"\bJ1\b", evidence) and "J1A" in evidence, "need both food forms"
    ess = {"2011-12": "5A", "2013-14": "5A", "2015-16": "5A",
           "2018-19": "6A", "2021-22": "6A"}
    if country == "Ethiopia" and wave in ess:
        section = ess[wave]
        assert re.search(rf"\bSect(?:ion )?{section}\b", evidence), section


def _check_references(root, country, wave, evidence, *, folder=None):
    folder = folder or wave
    files = list(FILE.finditer(evidence))
    assert files, "no resolvable file reference"
    unmatched = FILE.sub("", evidence)
    assert not re.search(r"(?:\b(?:Documentation|Data1?|lsms_library|slurm_logs|_)|\.coder)/",
                         unmatched), f"unparsed path in {unmatched}"
    forms = []
    for ref in files:
        path = Path(ref[0])
        assert not path.is_absolute() and ".." not in path.parts, path
        # Accept repository, countries-directory and country-relative paths.
        if path.is_relative_to(COUNTRIES):
            path = path.relative_to(COUNTRIES)
        if path.parts[0] == country:
            path = path.relative_to(country)
        # Early GLSS transcripts have identical headings *and* wording.
        if path.parts[0] == "slurm_logs" and re.fullmatch(r"\d{4}-\d{2}", path.stem):
            assert path.stem == wave, f"wrong visit transcript for {wave}"
        if path.parts[0] not in {"lsms_library", "slurm_logs", ".coder"}:
            # The 2009-10 DDI covers both surveys and explicitly compares
            # the earlier instrument.
            earlier = (country == "Uganda" and folder == "2009-10" and
                       str(path) == "2005-06/Documentation/UNHS.2005-06.Household.Questionnaire.FINAL.pdf")
            assert path.parts[0] in {"_", folder} or earlier, f"wrong country or wave: {path}"
            path = COUNTRIES / country / path
        if re.fullmatch(PROVIDER, path.suffix[1:], re.I):
            sidecar = root / (str(path) + ".dvc")
            assert sidecar.is_file(), f"missing sidecar for {path}"
            outs = yaml.safe_load(sidecar.read_text(encoding="utf-8"))["outs"]
            assert [out["path"] for out in outs] == [path.name], f"wrong output for {path}"
            if "Documentation" in path.parts:
                forms.append(path.name.lower())
        else:
            _check_text(root / path, evidence[ref.end():])
    _check_forms(country, wave, folder, evidence, forms)


with CSV.open(encoding="utf-8", newline="") as source:
    ROWS = list(csv.DictReader(source))


@pytest.fixture(scope="module")
def folder_maps():
    # The two multi-round layouts in this inventory.
    return {c: Country(c).wave_folder_map for c in ("Nigeria", "Tanzania")}


@pytest.mark.parametrize("row", ROWS, ids=lambda r: f"{r['country']}-{r['wave']}")
def test_recall_citations_resolve(row, folder_maps):
    country, wave, evidence = row["country"], row["wave"], row["evidence"]
    if not evidence:
        assert row["basis"] == "not-recorded"
        return
    folder = folder_maps.get(country, {}).get(wave, wave)
    _check_references(ROOT, country, wave, evidence, folder=folder)


@pytest.mark.parametrize("country,wave,before,after,reason", [
    ("Benin", "2018-19", "household_excel_vague2", "community_excel_vague2",
     "expected household questionnaire"),
    ("GhanaLSS", "1987-88", "1987-88.org", "1988-89.org", "wrong visit transcript"),
    ("Nigeria", "2018Q3", "pp_w4_household", "ph_w4_household", "wrong GHS visit"),
    ("Tanzania", "2010-11", "pp. 93–94", "pp. 91–92", "wrong UPQ pages"),
    ("Tanzania", "2020-21", "J1A", "J1", "need both food forms"),
    ("Ethiopia", "2018-19", "Section 6A Q1", "Section 5A Q1", "6A"),
])
def test_existing_wrong_target(country, wave, before, after, reason, folder_maps):
    evidence = next(r["evidence"] for r in ROWS
                    if (r["country"], r["wave"]) == (country, wave))
    folder = folder_maps.get(country, {}).get(wave, wave)
    assert before in evidence
    with pytest.raises(AssertionError, match=reason):
        _check_references(ROOT, country, wave, evidence.replace(before, after), folder=folder)


def test_existing_heading_and_quote_in_the_wrong_section(tmp_path):
    path = tmp_path / "lsms_library/countries/Example/_/CONTENTS.org"
    path.parent.mkdir(parents=True)
    citation = "_/CONTENTS.org § Food — “consumed last week”"
    path.write_text("* Food\nItems consumed\nlast week\n* Other\n")
    _check_references(tmp_path, "Example", "2020", citation)
    path.write_text("* Food\nNumeric item codes\n* Other\nItems consumed last week\n")
    with pytest.raises(AssertionError, match="occurs 0 times"):
        _check_references(tmp_path, "Example", "2020", citation)


@pytest.mark.parametrize("bad,reason", [
    ("_/retired.py “seven days”", "missing text source"),
    ("_/CONTENTS.org:1", "exact quotation"),
    ("_/CONTENTS.org § Retired — “seven days”", "expected one heading"),
    ("_/CONTENTS.org “seven days”", "occurs 2 times"),
    ("_/CONTENTS.org “first seven days” and “wrong question”", "occurs 0 times"),
    ("_/CONTENTS.org “first seven days” and “wrong question", "unfinished quotation"),
    ("2019/Documentation/form.pdf", "wrong country or wave"),
    ("2020/Documentation/missing form.pdf", "missing sidecar"),
    ("2020/Documentation/mistyped.pff", "unparsed path"),
    ("2020/Documentation/wrong.pdf", "wrong output"),
])
def test_bad_secondary_reference_fails(tmp_path, bad, reason):
    root = tmp_path / COUNTRIES / "Example"
    (root / "_").mkdir(parents=True)
    (root / "_/CONTENTS.org").write_text("* Food\nfirst seven days, last seven days\n")
    docs = root / "2020/Documentation"
    docs.mkdir(parents=True)
    (docs / "wrong.pdf.dvc").write_text("outs:\n- path: other.pdf\n")
    with pytest.raises(AssertionError, match=reason):
        _check_references(tmp_path, "Example", "2020",
                          f"_/CONTENTS.org “first seven days” (and {bad})")
