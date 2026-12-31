"""Opt-in read-only C4 audit for GhanaLSS 1987-88 & 1988-89 food_security (GH #1131).

Re-checks the two ``unsure`` rows in ``.coder/coverage/absent_verdicts.csv`` for
``GhanaLSS`` ``food_security`` (``1987-88`` / GLSS1 and ``1988-89`` / GLSS2)
using four checks.  Together they are evidence for a human reader, not a closing
verdict: the dictionaries carry variable NAMES only (C1 is partial), three
sub-modules are missing from the scan, and the 1988-89 PDF is the 1987-88 scan
republished.  :func:`evaluate_food_security_c4_verdicts` therefore returns
``unsure`` for both waves on the held files, and names the checks that failed:

1. **78-page CCITT-fax PDF stream & decoded-pixel identity** between
   ``1987-88/Documentation/questionnaire/GHA_1987_GLSS_Questionnaire_EN.pdf``
   and ``1988-89/Documentation/questionnaire/GHA_1988_GLSS_Household_Questionnaire_EN.pdf``.
   Uses a pure-Python PDF 1.6 object/ObjStm parser and synthetic single-strip
   TIFF wrapping for Pillow decoding (no ``pypdf``, ``pdfminer``, or
   ``poppler`` dependency).
2. **78-page visual scan inventory** (``GLSS12_SCAN_PAGE_INVENTORY``), a
   hand-made attestation (nothing here reads the page images' text),
   recording every page's form-block id, printed page number, section title,
   and whether any food-security / hunger / meal-skipping item appears, while
   explicitly noting:
   - cover p. 1 carries handwritten ``"CLUSTER 03 HOUSEHOLD 07"`` on an
     otherwise blank questionnaire booklet;
   - pp. 4--5 contain Sections ``0B`` and ``0C`` (which the joint BID notes are
     only distributed for ``1988-89``);
   - pp. 77--78 contain rotated portrait sheets pen-annotated ``GLSY2.Y17A`` and
     ``GLSY2.17C`` (``1988-89``-only cognitive skills test modules);
   - three short sub-modules present in the ``.DAT``/``.DCT`` files are omitted
     from the 78-page scan: Section ``14B`` (Miscellaneous Income, printed
     p. 47), Section ``16B`` (Anthropometrics -- Round Two), and Section
     ``17B`` (Cognitive Skills Tests -- Round Two, ``1988-89`` only);
   - Section ``9D4`` Q55 (PDF p. 50, ``Y09D4C.DCT``) asks farm households about
     crops currently stored for household consumption -- a crop-storage
     inventory item, not a household food-security / hunger-experience battery.
3. **Complete ``.DCT`` dictionary sweep** across all 77 ``1987-88`` and all 93
   ``1988-89`` fixed-format ASCII data dictionaries (1,608 and 4,320 variables
   respectively): confirms zero variable labels in either wave, zero new
   variable names added in ``1988-89`` to any of the 71 shared household ``Y*``
   files (three of them drop names), exact 1-to-1 match of the 5 ``1988-89``-only household ``Y*`` files
   (``Y00B``, ``Y00C``, ``Y17A``, ``Y17B``, ``Y17C``) to the joint BID, and
   zero food-security / hunger / meal-skipping variables across all 170 files.
4. **Joint Basic Information Document text audit** of both
   ``1988-89/Documentation/technical document/GHA_1988_GLSS_Basicinfo_EN.pdf``
   (Aug 1993, 56 pp) and
   ``1987-88/Documentation/technical document/GHA_1987_GLSS_Basicinfo_EN.pdf``
   (Mar 1999, 60 pp): verifies PDF p. 3's verbatim ``"In 1988-89 the household,
   community and price questionnaires were repeated"`` statement, the full
   §2.1 module list (Sections ``0A``--``17C``), the explicit ``1988-89``-only
   flags for ``0B``/``0C`` and ``17A``--``17C``, and the absence of any
   food-security module in §2.1.

Strictly read-only: never mutates ``.coder/coverage/``, never writes in-tree
files and never invokes the ``dvc`` CLI.  Sources are resolved through
``local_tools._ensure_dvc_pulled``, which may fetch a blob that is not cached.
"""
from __future__ import annotations

import hashlib
import io
import re
import struct
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

import yaml
from PIL import Image

from lsms_library import local_tools
from lsms_library.paths import countries_root, data_root

GLSS1_WAVE: str = "1987-88"
GLSS2_WAVE: str = "1988-89"

GLSS1_QUESTIONNAIRE_REL: str = (
    "1987-88/Documentation/questionnaire/GHA_1987_GLSS_Questionnaire_EN.pdf"
)
GLSS2_QUESTIONNAIRE_REL: str = (
    "1988-89/Documentation/questionnaire/GHA_1988_GLSS_Household_Questionnaire_EN.pdf"
)
GLSS1_BASICINFO_REL: str = (
    "1987-88/Documentation/technical document/GHA_1987_GLSS_Basicinfo_EN.pdf"
)
GLSS2_BASICINFO_REL: str = (
    "1988-89/Documentation/technical document/GHA_1988_GLSS_Basicinfo_EN.pdf"
)

EXPECTED_SCAN_PAGE_COUNT: int = 78

#: First 16 hex digits of the SHA-256 over the 78 concatenated per-page pixel
#: digests of the scan ``GLSS12_SCAN_PAGE_INVENTORY`` describes.  It ties the
#: inventory to that edition: another scan with 78 pages is not the one read.
REVIEWED_SCAN_PIXEL_DIGEST: str = "327e4c3897a1b755"

#: ``.DCT`` files each wave ships.  A sweep of fewer has not covered the wave.
EXPECTED_DCT_FILE_COUNTS: Mapping[str, int] = {GLSS1_WAVE: 77, GLSS2_WAVE: 93}

#: Sub-modules present in the ``.DAT``/``.DCT`` distribution and BID §2.1 that
#: are absent from the 78-page scanned PDF booklet.
OMITTED_SCAN_SUBMODULES: tuple[dict[str, Any], ...] = (
    {
        "section": "14B",
        "title": "Section 14 Part B: Miscellaneous Income",
        "waves": ("1987-88", "1988-89"),
        "dct_file": "Y14B.DCT",
        "expected_scan_gap": "between PDF p. 73 (14A, printed p. 46a) and PDF p. 74 (15A)",
        "bid_summary": "Other income such as employee welfare funds, dowries, or susu.",
        "dct_substantive_vars": ("OINCD", "OTHINC"),
    },
    {
        "section": "16B",
        "title": "Section 16 Part B: Anthropometrics -- Round Two",
        "waves": ("1987-88", "1988-89"),
        "dct_file": "Y16B.DCT",
        "expected_scan_gap": "after PDF p. 76 (16A Round One) and before PDF p. 77 (17A)",
        "bid_summary": "Round Two anthropometric re-weighing and re-measurement.",
        "dct_substantive_vars": (
            "PID",
            "AGEB",
            "SEXB",
            "INTDB",
            "INTMB",
            "INTYB",
            "WTB",
            "HTB",
            "NOMSRB",
        ),
    },
    {
        "section": "17B",
        "title": "Section 17 Part B: Cognitive Skills Tests -- Round Two",
        "waves": ("1988-89",),
        "dct_file": "Y17B.DCT",
        "expected_scan_gap": "between PDF p. 77 (17A Round One) and PDF p. 78 (17C)",
        "bid_summary": "Round Two advanced reading and advanced mathematics test scores (1988-89 only).",
        "dct_substantive_vars": (
            "PID",
            "AGEY",
            "DAYT2",
            "MOT2",
            "YRT2",
            "TESTS2",
            "ADVREAD",
            "ADVMATH",
            "NOTEST2",
        ),
    },
)

#: Expected household ``Y*`` files that exist only in 1988-89 per BID §2.1 & App. B.
EXPECTED_1988_ONLY_Y_DCTS: frozenset[str] = frozenset(
    {"Y00B.DCT", "Y00C.DCT", "Y17A.DCT", "Y17B.DCT", "Y17C.DCT"}
)

#: Broad substring regex for sweeping ``.DCT`` variable names for any plausible
#: food-security / hunger / meal-skipping / food-adequacy / coping variable.
FOOD_SECURITY_DCT_PATTERN: re.Pattern[str] = re.compile(
    r"food|hung|meal|skip|worri|adeq|short|cop|ration|eat|famine|starv|"
    r"diet|calor|nutr|avail|scar|lack|enoug|sec",
    re.IGNORECASE,
)

#: Explicit classification of known benign substring hits from
#: ``FOOD_SECURITY_DCT_PATTERN`` in GLSS1/GLSS2 ``.DCT`` dictionaries.  Any hit
#: outside this allow-list is flagged as an unreviewed candidate.
BENIGN_DCT_SUBSTRING_HITS: Mapping[tuple[str, str], str] = {
    ("COMM.DCT", "SECSCH"): "community secondary school indicator",
    ("COMM.DCT", "DISECSCH"): "distance to secondary school",
    ("COMM.DCT", "YRSECBLT"): "year secondary school built",
    ("COMM.DCT", "COPSERV1"): "community cooperative service 1",
    ("COMM.DCT", "COPSERV2"): "community cooperative service 2",
    ("COMM.DCT", "COPSERV3"): "community cooperative service 3",
    ("COMM.DCT", "COPSERV4"): "community cooperative service 4",
    ("COMM.DCT", "INSECT"): "community insecticide usage",
    ("EXPEND.DCT", "PFOOD"): "constructed purchased food expenditure aggregate",
    ("EXPEND.DCT", "HPFOOD"): "constructed home-produced food value aggregate",
    ("EXPEND.DCT", "NFOODA"): "constructed non-food expenditure aggregate A",
    ("EXPEND.DCT", "NFOODB"): "constructed non-food expenditure aggregate B",
    ("EXPEND.DCT", "FOODEXP"): "constructed total food expenditure aggregate",
    ("MSCHOOLC.DCT", "REPEATER"): "middle school grade repeater count",
    ("PSCHOOLC.DCT", "REPEATER"): "primary school grade repeater count",
    ("Y00B.DCT", "SECTION"): "questionnaire section number in survey results grid",
    ("Y05B4.DCT", "SOCSEC"): "main job (7d) social security entitlement",
    ("Y05D.DCT", "REPSEC"): "job search report/sector field",
    ("Y05E4.DCT", "SOCSECY"): "main job (12m) social security entitlement",
    ("Y12A.DCT", "FOODCD"): "Section 12A food item code (301-361)",
    ("Y12A.DCT", "FOODBLV"): "Section 12A bought since last visit (Y/N)",
    ("Y12A.DCT", "CFOODBLV"): "Section 12A amount spent since last visit",
    ("Y12A.DCT", "MFOODBLY"): "Section 12A months purchased in last 12m",
    ("Y12A.DCT", "TFOODB"): "Section 12A purchase frequency count",
    ("Y12A.DCT", "UTFOODB"): "Section 12A purchase frequency time unit",
    ("Y12A.DCT", "CFOODB"): "Section 12A usual amount spent each time",
    ("Y12B.DCT", "FOODCD"): "Section 12B home-produced food item code (301-360)",
    ("Y12B.DCT", "MFOODCLY"): "Section 12B months consumed in last 12m",
    ("Y12B.DCT", "TFOODC"): "Section 12B consumption frequency count",
    ("Y12B.DCT", "UTFOODC"): "Section 12B consumption frequency time unit",
    ("Y12B.DCT", "VFOODCPD"): "Section 12B market value of home produce consumed",
}

#: Complete BID §2.1 household questionnaire section codes (Sections 0A--17C).
BID_HOUSEHOLD_SECTIONS: tuple[str, ...] = (
    "0A", "0B", "0C",
    "1A", "1B", "1C",
    "2A", "2B",
    "3I", "3II",
    "4",
    "5A", "5B", "5C", "5D", "5E", "5F", "5G", "5H",
    "6",
    "7",
    "8",
    "9A", "9B", "9C", "9D", "9E", "9F", "9G", "9H", "9I", "9J", "9K",
    "10A", "10B", "10C", "10D",
    "11A", "11B", "11C", "11D",
    "12A", "12B",
    "13A", "13B",
    "14A", "14B",
    "15A", "15B", "15C",
    "16A", "16B",
    "17A", "17B", "17C",
)


@dataclass(frozen=True)
class ScanPageEntry:
    """One page of the 78-page scanned GLSS1/GLSS2 household questionnaire."""

    pdf_page: int
    block_id: str
    printed_page: str
    section: str
    title: str
    orientation: str
    food_security_item: bool = False
    note: str = ""

    @property
    def section_codes(self) -> tuple[str, ...]:
        """BID section codes on the page (``9G-9I`` covers 9G, 9H and 9I)."""
        if "-" not in self.section:
            return (self.section,)
        first, last = self.section.split("-")
        lo, hi = (BID_HOUSEHOLD_SECTIONS.index(x) for x in (first, last))
        return BID_HOUSEHOLD_SECTIONS[lo : hi + 1]


#: Page inventory of ``GHA_1987_GLSS_Questionnaire_EN.pdf``, written by hand from
#: its page images (``GHA_1988_GLSS_Household_Questionnaire_EN.pdf`` has the same
#: 78).  No code reads the pages, so its titles and flags are an attestation.
GLSS12_SCAN_PAGE_INVENTORY: tuple[ScanPageEntry, ...] = (
    ScanPageEntry(1, "", "", "Cover", "Republic of Ghana Statistical Service / Ghana Living Standards Survey / Household Questionnaire", "landscape", False, 'Blank booklet cover with handwritten "CLUSTER 03 HOUSEHOLD 07"'),
    ScanPageEntry(2, "", "", "Title", "Title page (near-blank): Ghana Living Standards Survey Household Questionnaire", "landscape"),
    ScanPageEntry(3, "0A", "1", "0A", "Survey Information (cluster, head, address, rounds 1-2, verification, data entry)", "landscape"),
    ScanPageEntry(4, "0B", "1a", "0B", "Summary of Survey Results (per-section visit/result grid, rounds 1-2)", "landscape", False, "BID §2.1 p. 4 notes 0B/0C data only available for 1988-89"),
    ScanPageEntry(5, "0C", "2", "0C", "Observations and Comments (interviewer & supervisor remarks, rounds 1-2)", "landscape", False, "BID §2.1 p. 4 notes 0B/0C data only available for 1988-89"),
    ScanPageEntry(6, "", "2a", "Divider", "Divider: PART B -- TO BE COMPLETED FOR ALL HOUSEHOLD MEMBERS", "landscape"),
    ScanPageEntry(7, "1B", "3", "1B", "Section 1 Part B: Information on Parents of Household Members", "landscape"),
    ScanPageEntry(8, "1C", "3a", "1C", "Section 1 Part C: Children Residing Elsewhere", "landscape"),
    ScanPageEntry(9, "2A", "4", "2A", "Section 2 Housing, Part A: Type of Dwelling", "landscape"),
    ScanPageEntry(10, "2B1", "4a", "2B", "Section 2 Part B: Housing Expenses (Q1-21)", "landscape"),
    ScanPageEntry(11, "2B2", "5", "2B", "Section 2 Part B: Housing Expenses (cont., Q22-41)", "landscape"),
    ScanPageEntry(12, "", "5a", "Divider", "Divider: Section 3 Education (members 5 years or older)", "landscape"),
    ScanPageEntry(13, "3i", "6", "3I", "Section 3 Education (Q1-18: literacy, attendance, completion)", "landscape"),
    ScanPageEntry(14, "3ii", "7", "3II", "Section 3 Education (Q19-25: expenses, scholarships, travel)", "landscape"),
    ScanPageEntry(15, "", "7a", "Divider", "Divider: Section 4 Health", "landscape"),
    ScanPageEntry(16, "4", "8", "4", "Section 4 Health (4-week illness/injury, consultations, vaccinations, live births)", "landscape"),
    ScanPageEntry(17, "", "8a", "Divider", "Divider: Section 5 Economic Activities (members 7 or older), Part A Time Use", "landscape"),
    ScanPageEntry(18, "5A", "9", "5A", "Section 5 Part A: Time Use and Job Search", "landscape"),
    ScanPageEntry(19, "5B1", "10", "5B", "Section 5 Part B: Main Job During the Past 7 Days", "landscape"),
    ScanPageEntry(20, "5B2", "11", "5B", "Section 5 Part B: Main Job During the Past 7 Days (cont.)", "landscape"),
    ScanPageEntry(21, "5B3", "12", "5B", "Section 5 Part B: Main Job During the Past 7 Days (cont.)", "landscape"),
    ScanPageEntry(22, "5B4", "13", "5B", "Section 5 Part B: Main Job During the Past 7 Days (end)", "landscape"),
    ScanPageEntry(23, "5C1", "14", "5C", "Section 5 Part C: Secondary Job During the Past 7 Days", "landscape"),
    ScanPageEntry(24, "5C2", "15", "5C", "Section 5 Part C: Secondary Job During the Past 7 Days (end)", "landscape"),
    ScanPageEntry(25, "5D", "16", "5D", "Section 5 Part D: Search for Additional Employment", "landscape"),
    ScanPageEntry(26, "5E1", "17", "5E", "Section 5 Part E: Main Job During the Past 12 Months", "landscape"),
    ScanPageEntry(27, "5E2", "18", "5E", "Section 5 Part E: Main Job During the Past 12 Months (cont.)", "landscape"),
    ScanPageEntry(28, "5E3", "19", "5E", "Section 5 Part E: Main Job During the Past 12 Months (cont.)", "landscape"),
    ScanPageEntry(29, "5E4", "20", "5E", "Section 5 Part E: Main Job During the Past 12 Months (end)", "landscape"),
    ScanPageEntry(30, "5F", "21", "5F", "Section 5 Part F: Employment History", "landscape"),
    ScanPageEntry(31, "5G1", "22", "5G", "Section 5 Part G: Secondary Job During the Past 12 Months", "landscape"),
    ScanPageEntry(32, "5G2", "23", "5G", "Section 5 Part G: Secondary Job During the Past 12 Months (end)", "landscape"),
    ScanPageEntry(33, "5H", "24", "5H", "Section 5 Part H: Other Activities (household chores)", "landscape"),
    ScanPageEntry(34, "", "24a", "Divider", "Divider: Section 6 Migration (members 7 or older)", "landscape"),
    ScanPageEntry(35, "6", "25", "6", "Section 6 Migration", "landscape"),
    ScanPageEntry(36, "7i", "26", "7", "Section 7 Respondents for Round Two (Q1-6)", "landscape"),
    ScanPageEntry(37, "7ii", "27", "7", "Section 7 Respondents for Round Two (Q7-10, food shopper & fertility respondent selection)", "landscape"),
    ScanPageEntry(38, "1A1", "27a", "1A", "Section 1 Part A: Household Roster -- Interviewer Instructions", "landscape", False, 'Bound after Section 7; standard membership definition ("live and eat their meals together")'),
    ScanPageEntry(39, "1A2", "28", "1A", "Section 1 Part A: Household Roster -- Grid", "landscape"),
    ScanPageEntry(40, "8", "29", "8", "Section 8 Characteristics of Housing; END OF ROUND ONE", "landscape"),
    ScanPageEntry(41, "", "29a", "Divider", "Divider: ROUND TWO", "landscape"),
    ScanPageEntry(42, "9A1", "30", "9A", "Section 9 Agro-Pastoral Activities, Part A: Land (Q1-14)", "landscape"),
    ScanPageEntry(43, "9A2", "31", "9A", "Section 9 Part A: Land (Q15-29)", "landscape"),
    ScanPageEntry(44, "9B1", "31a", "9B", "Section 9 Part B: Crops (crops 1-16)", "landscape"),
    ScanPageEntry(45, "9B2", "32", "9B", "Section 9 Part B: Crops (end, crops 17-32)", "landscape"),
    ScanPageEntry(46, "9C", "32a", "9C", "Section 9 Part C: Age of Tree Crops", "landscape"),
    ScanPageEntry(47, "9D1", "33", "9D", "Section 9 Part D: Farm Inputs (Q1-19)", "landscape"),
    ScanPageEntry(48, "9D2", "33a", "9D", "Section 9 Part D: Farm Inputs (cont., Q20-36)", "landscape"),
    ScanPageEntry(49, "9D3", "34", "9D", "Section 9 Part D: Farm Inputs (cont., Q37-46)", "landscape"),
    ScanPageEntry(50, "9D4", "34a", "9D", "Section 9 Part D: Farm Inputs (cont., Q47-57: sharecropping & Q55 crop storage for home consumption)", "landscape", False, "Topically nearest non-FIES item: Q55 asks farm households if storing crops for household consumption (Y09D4C.DCT: CRCDHOMC, CRHOMCNO, CRHOMCWK)"),
    ScanPageEntry(51, "9D5", "35", "9D", "Section 9 Part D: Farm Inputs (end, Q58-61: extension contacts)", "landscape"),
    ScanPageEntry(52, "9E", "35a", "9E", "Section 9 Part E: Sales of Food Products Made from Homegrown Crops", "landscape"),
    ScanPageEntry(53, "9F", "36", "9F", "Section 9 Part F: Livestock", "landscape"),
    ScanPageEntry(54, "9G/9H/9I", "36a", "9G-9I", "Section 9 Part G Animal Products; Part H Livestock Extension; Part I Livestock Expenditures", "landscape"),
    ScanPageEntry(55, "9J/9K", "37", "9J-9K", "Section 9 Part J Hand Tools; Part K Farming Equipment", "landscape"),
    ScanPageEntry(56, "10A", "37a", "10A", "Section 10 Non-Farm Self-Employment, Part A: Working Conditions", "landscape"),
    ScanPageEntry(57, "10B", "38", "10B", "Section 10 Part B: Expenditures", "landscape"),
    ScanPageEntry(58, "10C", "38a", "10C", "Section 10 Part C: Revenues", "landscape"),
    ScanPageEntry(59, "10D", "39", "10D", "Section 10 Part D: Business Assets", "landscape"),
    ScanPageEntry(60, "11A", "39a", "11A", "Section 11 Expenditures and Inventory of Durable Goods, Part A: Daily Expenses", "landscape"),
    ScanPageEntry(61, "11B", "40", "11B", "Section 11 Part B: Annual Expenses", "landscape"),
    ScanPageEntry(62, "11C", "40a", "11C", "Section 11 Part C: Inventory of Durable Goods", "landscape"),
    ScanPageEntry(63, "11D", "41", "11D", "Section 11 Part D: Expenses for Remittances", "landscape"),
    ScanPageEntry(64, "12A1", "41a", "12A", "Section 12 Food Expenses and Home Production, Part A: Food Expenses (items 301-315)", "landscape", False, "Purchase Y/N, amount since last visit, months, frequency, usual amount only"),
    ScanPageEntry(65, "12A2", "42", "12A", "Section 12 Part A: Food Expenses (items 316-331)", "landscape"),
    ScanPageEntry(66, "12A3", "42a", "12A", "Section 12 Part A: Food Expenses (items 332-346)", "landscape"),
    ScanPageEntry(67, "12A4", "43", "12A", "Section 12 Part A: Food Expenses (items 347-361, end)", "landscape"),
    ScanPageEntry(68, "12B1", "43a", "12B", "Section 12 Part B: Consumption of Home Production (items 301-330)", "landscape", False, "Home-grown consumption Y/N, months, frequency, market value only"),
    ScanPageEntry(69, "12B2", "44", "12B", "Section 12 Part B: Consumption of Home Production (items 332-360, end)", "landscape"),
    ScanPageEntry(70, "13A1", "45", "13A", "Section 13 Fertility, Part A: Fertility History (Q1-11)", "landscape"),
    ScanPageEntry(71, "13A2", "45a", "13A", "Section 13 Part A: Fertility History (Q12-26)", "landscape"),
    ScanPageEntry(72, "13B", "46", "13B", "Section 13 Part B: Birth Control", "landscape"),
    ScanPageEntry(73, "14A", "46a", "14A", "Section 14 Other Income, Part A: Income from Remittances", "landscape", False, "Section 14 Part B (printed p. 47, Y14B.DCT) omitted from scan"),
    ScanPageEntry(74, "", "", "15A", "Section 15 Credit and Savings, Part A: Money and Goods Lent and Borrowed", "portrait_rotated"),
    ScanPageEntry(75, "", "", "15B-15C", "Section 15 Part B: Loans Contracted (col. 16 reason: Farm/Business/School/Other); Part C: Savings; END OF SECOND ROUND", "portrait_rotated"),
    ScanPageEntry(76, "", "", "16A", "Section 16 Part A: Anthropometrics -- Round One", "portrait_rotated", False, "Section 16 Part B (Round Two, Y16B.DCT) omitted from scan"),
    ScanPageEntry(77, "", "", "17A", 'Section 17 Part A: Cognitive Skills Tests -- Round One (pen-annotated "GLSY2.Y17A" + DCT varnames)', "portrait_rotated", False, "1988-89 only per BID §2.1; Section 17B (Round Two, Y17B.DCT) omitted from scan"),
    ScanPageEntry(78, "", "", "17C", 'Section 17 Part C: Cognitive Skills Tests -- Household Level Information (pen-annotated "GLSY2.17C" + school distance varnames)', "portrait_rotated", False, "1988-89 only per BID §2.1"),
)


# ---------------------------------------------------------------------------
# Sanctioned L1 DVC resolution (never calls dvc CLI or writes in-tree)
# ---------------------------------------------------------------------------
def resolve_dvc_tracked_blob(rel_path: str | Path) -> Path:
    """Resolve a GhanaLSS DVC-tracked file to its local L1 cache blob.

    Calls ``local_tools._ensure_dvc_pulled`` as the sanctioned warm hook, then
    reads the ``.dvc`` sidecar under ``countries_root() / 'GhanaLSS'`` and
    locates the content-addressed blob under ``data_root() / 'dvc-cache'``.
    """
    ghana_root = countries_root() / "GhanaLSS"
    target = ghana_root / Path(rel_path)
    sidecar = Path(f"{target}.dvc")
    if not sidecar.exists():
        raise FileNotFoundError(f"DVC sidecar not found: {sidecar}")

    local_tools._ensure_dvc_pulled(str(target))
    meta = yaml.safe_load(sidecar.read_text(encoding="utf-8"))
    md5 = str(meta["outs"][0]["md5"])
    cache_root = data_root() / "dvc-cache"
    for candidate in (
        cache_root / md5[:2] / md5[2:],
        cache_root / "files" / "md5" / md5[:2] / md5[2:],
    ):
        if candidate.exists():
            return candidate
    raise FileNotFoundError(
        f"DVC blob not present in local L1 cache for {rel_path} (md5={md5})"
    )


# ---------------------------------------------------------------------------
# Pure-Python PDF 1.3 / 1.6 parser + CCITT Group-4 TIFF->Pillow decoder
# ---------------------------------------------------------------------------
def parse_pdf_objects(raw: bytes) -> dict[int, bytes]:
    """Parse indirect PDF objects, unpacking any Flate-compressed ``/ObjStm``.

    Works purely with Python's stdlib (``re`` + ``zlib``) so the audit runs in
    minimal environments without ``pypdf`` or ``pdfminer``.
    """
    objs: dict[int, bytes] = {}
    pos = 0
    obj_re = re.compile(rb"(?:^|[\r\n])(\d+)\s+\d+\s+obj\b")
    while True:
        m = obj_re.search(raw, pos)
        if not m:
            break
        oid = int(m.group(1))
        body_start = m.end()
        end_m = re.search(rb"\bendobj\b", raw[body_start:])
        search_limit = body_start + (end_m.start() if end_m else 4096)
        st_m = re.search(rb"stream(?:\r\n|\n|\r)", raw[body_start:search_limit])
        if st_m:
            dict_part = raw[body_start : body_start + st_m.start()]
            s_start = body_start + st_m.end()
            lm = re.search(rb"/Length\s+(\d+)\b(?!\s+\d+\s+R)", dict_part)
            if lm:
                s_end = s_start + int(lm.group(1))
                em = re.search(rb"\bendobj\b", raw[s_end:])
                body_end = s_end + (em.start() if em else 0)
            else:
                em = re.search(rb"endstream[\r\n\s]*endobj\b", raw[s_start:])
                body_end = s_start + (em.start() + len(b"endstream") if em else 0)
        else:
            body_end = body_start + (end_m.start() if end_m else 0)
        objs[oid] = raw[body_start:body_end]
        pos = body_end + 6

    for _oid, body in list(objs.items()):
        if not re.search(rb"/Type\s*/ObjStm\b", body):
            continue
        st_m = re.search(rb"stream(?:\r\n|\n|\r)", body)
        if not st_m:
            continue
        dict_part = body[: st_m.start()]
        s_start = st_m.end()
        lm = re.search(rb"/Length\s+(\d+)\b(?!\s+\d+\s+R)", dict_part)
        if lm:
            s_bytes = body[s_start : s_start + int(lm.group(1))]
        else:
            s_bytes = body[s_start : body.rfind(b"endstream")].rstrip(b"\r\n")
        dec = (
            zlib.decompress(s_bytes)
            if re.search(rb"/FlateDecode\b", dict_part)
            else s_bytes
        )
        first = int(re.search(rb"/First\s+(\d+)", dict_part).group(1))
        count = int(re.search(rb"/N\s+(\d+)", dict_part).group(1))
        hdr = dec[:first].decode("ascii").split()
        pairs = [(int(hdr[2 * i]), int(hdr[2 * i + 1])) for i in range(count)]
        for idx, (inner_oid, off) in enumerate(pairs):
            start = first + off
            end = first + pairs[idx + 1][1] if idx + 1 < count else len(dec)
            objs[inner_oid] = dec[start:end]
    return objs


def _ordered_page_ids(objs: Mapping[int, bytes]) -> list[int]:
    """Walk ``/Catalog -> /Pages -> /Kids`` in document page order."""
    cat_id = next(
        (oid for oid, body in objs.items() if re.search(rb"/Type\s*/Catalog\b", body)),
        None,
    )
    if cat_id is None:
        raise ValueError("PDF missing /Type /Catalog object")
    pm = re.search(rb"/Pages\s+(\d+)\s+\d+\s+R", objs[cat_id])
    if not pm:
        raise ValueError("PDF /Catalog missing /Pages reference")
    pages_id = int(pm.group(1))
    ordered: list[int] = []

    def walk(nid: int) -> None:
        body = objs[nid]
        if re.search(rb"/Type\s*/Pages\b", body):
            km = re.search(rb"/Kids\s*\[(.*?)\]", body, re.DOTALL)
            if km:
                for kid in re.findall(rb"(\d+)\s+\d+\s+R", km.group(1)):
                    walk(int(kid))
        elif re.search(rb"/Type\s*/Page\b", body):
            ordered.append(nid)

    walk(pages_id)
    return ordered


def ccitt_to_tiff(
    raw: bytes,
    width: int,
    height: int,
    k: int = -1,
    blackis1: bool = False,
    byte_align: bool = False,
) -> bytes:
    """Wrap a raw PDF ``CCITTFaxDecode`` stream in a minimal single-strip TIFF."""
    if width <= 0 or height <= 0:
        raise ValueError(f"Invalid CCITT image dimensions: {width}x{height}")
    compression = 4 if k < 0 else 3  # Group 4 (T.6) vs Group 3 (T.4)
    short_t, long_t = 3, 4
    tags: list[tuple[int, int, int, int]] = [
        (256, long_t, 1, width),
        (257, long_t, 1, height),
        (258, short_t, 1, 1),
        (259, short_t, 1, compression),
        (262, short_t, 1, 1 if blackis1 else 0),
        (266, short_t, 1, 1),
        (273, long_t, 1, 0),
        (277, short_t, 1, 1),
        (278, long_t, 1, height),
        (279, long_t, 1, len(raw)),
        (
            (293, long_t, 1, 0)
            if compression == 4
            else (292, long_t, 1, (1 if k > 0 else 0) | (4 if byte_align else 0))
        ),
    ]
    tags.sort()
    ifd_offset = 8
    data_offset = ifd_offset + 2 + 12 * len(tags) + 4
    out = bytearray(
        b"II" + struct.pack("<HI", 42, ifd_offset) + struct.pack("<H", len(tags))
    )
    for tag, typ, count, val in tags:
        if tag == 273:
            val = data_offset
        if typ == short_t:
            out += struct.pack("<HHIHH", tag, typ, count, val, 0)
        else:
            out += struct.pack("<HHII", tag, typ, count, val)
    out += struct.pack("<I", 0)
    out += raw
    return bytes(out)


def extract_ccitt_page_digests(pdf_bytes: bytes) -> dict[str, Any]:
    """Extract page-ordered CCITT stream & decoded PIL pixel digests from a PDF.

    Takes the first CCITT image on each page; overlays, if any, are not compared.
    """
    objs = parse_pdf_objects(pdf_bytes)
    page_ids = _ordered_page_ids(objs)
    font_count = len(re.findall(rb"/Font\b", pdf_bytes))
    pages: list[dict[str, Any]] = []

    for pno, pid in enumerate(page_ids, start=1):
        pbody = objs[pid]
        rm = re.search(rb"/Resources\s+(\d+)\s+\d+\s+R", pbody)
        res_body = objs[int(rm.group(1))] if rm else pbody
        xm = re.search(rb"/XObject\s+(\d+)\s+\d+\s+R", res_body)
        if xm:
            xbody = objs[int(xm.group(1))]
        else:
            xm2 = re.search(rb"/XObject\s*<<(.*?)>>", res_body, re.DOTALL)
            xbody = xm2.group(1) if xm2 else b""

        entry: dict[str, Any] | None = None
        for xname, xoid_b in re.findall(rb"/([A-Za-z0-9_.-]+)\s+(\d+)\s+\d+\s+R", xbody):
            xobj = objs[int(xoid_b)]
            if not re.search(rb"/Subtype\s*/Image\b", xobj):
                continue
            st_m = re.search(rb"stream(?:\r\n|\n|\r)", xobj)
            if not st_m:
                continue
            dict_part = xobj[: st_m.start()]
            if not re.search(rb"/CCITTFaxDecode\b", dict_part):
                continue
            s_start = st_m.end()
            lm = re.search(rb"/Length\s+(\d+)\b(?!\s+\d+\s+R)", dict_part)
            if lm:
                stream_data = xobj[s_start : s_start + int(lm.group(1))]
            else:
                stream_data = xobj[s_start : xobj.rfind(b"endstream")].rstrip(b"\r\n")
            if re.search(rb"/FlateDecode\b", dict_part):
                stream_data = zlib.decompress(stream_data)

            w = int(re.search(rb"/Width\s+(\d+)", dict_part).group(1))
            h = int(re.search(rb"/Height\s+(\d+)", dict_part).group(1))
            km = re.search(rb"/K\s+(-?\d+)", dict_part)
            k = int(km.group(1)) if km else 0
            cm = re.search(rb"/Columns\s+(\d+)", dict_part)
            cols = int(cm.group(1)) if cm else w
            rm2 = re.search(rb"/Rows\s+(\d+)", dict_part)
            rows = int(rm2.group(1)) if rm2 else h
            blackis1 = bool(re.search(rb"/BlackIs1\s+true\b", dict_part))
            byte_align = bool(re.search(rb"/EncodedByteAlign\s+true\b", dict_part))

            tiff = ccitt_to_tiff(stream_data, cols, rows, k, blackis1, byte_align)
            img = Image.open(io.BytesIO(tiff))
            img.load()
            entry = {
                "page": pno,
                "xobject": xname.decode("ascii"),
                "width": w,
                "height": h,
                "columns": cols,
                "rows": rows,
                "k": k,
                "blackis1": blackis1,
                "stream_len": len(stream_data),
                "stream_sha256": hashlib.sha256(stream_data).hexdigest(),
                "pixel_size": img.size,
                "pixel_mode": img.mode,
                "pixel_sha256": hashlib.sha256(img.tobytes()).hexdigest(),
            }
            break
        if entry is None:
            raise ValueError(f"PDF page {pno} has no CCITTFaxDecode image XObject")
        pages.append(entry)

    pixel_digest = hashlib.sha256(
        "".join(p["pixel_sha256"] for p in pages).encode("ascii")
    ).hexdigest()
    return {
        "scan_pixel_digest": pixel_digest[:16],
        "file_bytes": len(pdf_bytes),
        "file_md5": hashlib.md5(pdf_bytes).hexdigest(),
        "page_count": len(pages),
        "font_object_count": font_count,
        "object_count": len(objs),
        "pages": pages,
        "_objects": objs,
    }


def _classify_pdf_object(body: bytes) -> str:
    """Classify a PDF object body for forensic diff reporting."""
    if re.search(rb"/Subtype\s*/Image\b", body):
        return "image_xobject"
    if re.search(rb"/Type\s*/Page\b(?!s)", body):
        return "page"
    if re.search(rb"/Type\s*/Pages\b", body):
        return "pages_tree"
    if re.search(rb"/Type\s*/XRef\b", body):
        return "xref_stream"
    if re.search(rb"/Type\s*/ObjStm\b", body):
        return "object_stream_wrapper"
    if re.search(rb"/Type\s*/Metadata\b", body):
        return "xmp_metadata"
    if re.search(rb"/Linearized\b", body):
        return "linearization_dict"
    if re.search(rb"/CreationDate\b|/ModDate\b|/Producer\b", body):
        return "info_dict"
    if re.search(rb"/Title\s*\(", body) and re.search(rb"/Parent\s+\d+", body):
        return "outline_bookmark"
    if re.search(rb"/Filter\s*/FlateDecode\b", body) and re.search(rb"/S\s+\d+", body):
        return "linearization_hint_stream"
    return "other"


def compare_questionnaire_pdfs(
    pdf_bytes_1987: bytes, pdf_bytes_1988: bytes
) -> dict[str, Any]:
    """Compare GLSS1 and GLSS2 questionnaire PDFs at file, object, stream, and pixel levels."""
    a = extract_ccitt_page_digests(pdf_bytes_1987)
    b = extract_ccitt_page_digests(pdf_bytes_1988)
    objs_a = a.pop("_objects")
    objs_b = b.pop("_objects")

    n_common = min(len(a["pages"]), len(b["pages"]))
    stream_diffs: list[int] = []
    pixel_diffs: list[int] = []
    param_diffs: list[int] = []
    for pa, pb in zip(a["pages"][:n_common], b["pages"][:n_common]):
        if pa["stream_sha256"] != pb["stream_sha256"]:
            stream_diffs.append(pa["page"])
        if pa["pixel_sha256"] != pb["pixel_sha256"]:
            pixel_diffs.append(pa["page"])
        if (pa["width"], pa["height"], pa["k"], pa["blackis1"]) != (
            pb["width"],
            pb["height"],
            pb["k"],
            pb["blackis1"],
        ):
            param_diffs.append(pa["page"])

    diff_objects: list[dict[str, Any]] = []
    for oid in sorted(set(objs_a) | set(objs_b)):
        ba = objs_a.get(oid)
        bb = objs_b.get(oid)
        if ba != bb:
            kind = _classify_pdf_object(ba or bb or b"")
            diff_objects.append({"oid": oid, "kind": kind})

    container_only_kinds = {
        "xref_stream",
        "object_stream_wrapper",
        "xmp_metadata",
        "linearization_dict",
        "info_dict",
        "outline_bookmark",
        "linearization_hint_stream",
    }
    non_container_diffs = [
        d for d in diff_objects if d["kind"] not in container_only_kinds
    ]

    info_a = objs_a.get(428, b"").decode("latin-1", errors="replace")
    info_b = objs_b.get(428, b"").decode("latin-1", errors="replace")

    return {
        "glss1_file_bytes": a["file_bytes"],
        "glss2_file_bytes": b["file_bytes"],
        "glss1_scan_pixel_digest": a["scan_pixel_digest"],
        "glss2_scan_pixel_digest": b["scan_pixel_digest"],
        "file_bytes_equal": pdf_bytes_1987 == pdf_bytes_1988,
        "glss1_page_count": a["page_count"],
        "glss2_page_count": b["page_count"],
        "glss1_font_count": a["font_object_count"],
        "glss2_font_count": b["font_object_count"],
        "identical_stream_pages": n_common - len(stream_diffs),
        "identical_pixel_pages": n_common - len(pixel_diffs),
        "identical_param_pages": n_common - len(param_diffs),
        "stream_diff_pages": stream_diffs,
        "pixel_diff_pages": pixel_diffs,
        "param_diff_pages": param_diffs,
        "all_pages_stream_and_pixel_identical": (
            a["page_count"] == b["page_count"]
            and not stream_diffs
            and not pixel_diffs
            and not param_diffs
        ),
        "total_objects_glss1": a["object_count"],
        "total_objects_glss2": b["object_count"],
        "differing_objects": diff_objects,
        "only_container_metadata_diffs": len(non_container_diffs) == 0,
        "glss1_info_snippet": info_a.strip(),
        "glss2_info_snippet": info_b.strip(),
        "portrait_rotated_pages": [
            p["page"] for p in a["pages"] if p["height"] > p["width"]
        ],
    }


def audit_held_questionnaire_pdfs() -> dict[str, Any]:
    """Run the 78-page stream/pixel identity audit on the held L1 questionnaire PDFs."""
    b1 = resolve_dvc_tracked_blob(GLSS1_QUESTIONNAIRE_REL).read_bytes()
    b2 = resolve_dvc_tracked_blob(GLSS2_QUESTIONNAIRE_REL).read_bytes()
    return compare_questionnaire_pdfs(b1, b2)


# ---------------------------------------------------------------------------
# Pure-Python PDF text extractor for Basic Information Documents
# ---------------------------------------------------------------------------
def _decode_stream(body: bytes) -> bytes:
    st_m = re.search(rb"stream(?:\r\n|\n|\r)", body)
    if not st_m:
        return b""
    dict_part = body[: st_m.start()]
    s_start = st_m.end()
    lm = re.search(rb"/Length\s+(\d+)\b(?!\s+\d+\s+R)", dict_part)
    if lm:
        raw = body[s_start : s_start + int(lm.group(1))]
    else:
        raw = body[s_start : body.rfind(b"endstream")].rstrip(b"\r\n")
    if re.search(rb"/FlateDecode\b", dict_part):
        try:
            return zlib.decompress(raw)
        except zlib.error:
            return zlib.decompress(raw.rstrip(b"\r\n"))
    return raw


def _unescape_pdf_literal(raw: bytes) -> str:
    out = bytearray()
    i = 0
    n = len(raw)
    while i < n:
        ch = raw[i]
        if ch == 92 and i + 1 < n:
            nxt = raw[i + 1]
            if nxt == ord("n"):
                out.append(10)
                i += 2
            elif nxt == ord("r"):
                out.append(13)
                i += 2
            elif nxt == ord("t"):
                out.append(9)
                i += 2
            elif nxt == ord("b"):
                out.append(8)
                i += 2
            elif nxt == ord("f"):
                out.append(12)
                i += 2
            elif nxt in (ord("("), ord(")"), 92):
                out.append(nxt)
                i += 2
            elif 48 <= nxt <= 55:
                oct_digits = bytes([nxt])
                j = i + 2
                while j < n and len(oct_digits) < 3 and 48 <= raw[j] <= 55:
                    oct_digits += bytes([raw[j]])
                    j += 1
                out.append(int(oct_digits, 8) & 0xFF)
                i = j
            elif nxt in (10, 13):
                i += 2
                if nxt == 13 and i < n and raw[i] == 10:
                    i += 1
            else:
                out.append(nxt)
                i += 2
        else:
            out.append(ch)
            i += 1
    return out.decode("cp1252", errors="replace")


def _extract_text_from_content_stream(content: bytes) -> str:
    lines: list[str] = []
    cur: list[str] = []
    for bt in re.finditer(rb"\bBT\b(.*?)\bET\b", content, re.DOTALL):
        blk = bt.group(1)
        i = 0
        n = len(blk)
        tokens: list[tuple[str, Any]] = []
        while i < n:
            c = blk[i]
            if c in b" \t\r\n\f":
                i += 1
            elif c == ord("("):
                depth = 1
                j = i + 1
                while j < n and depth > 0:
                    if blk[j] == 92:
                        j += 2
                        continue
                    if blk[j] == ord("("):
                        depth += 1
                    elif blk[j] == ord(")"):
                        depth -= 1
                    j += 1
                tokens.append(("STR", blk[i + 1 : j - 1]))
                i = j
            elif c == ord("["):
                j = i + 1
                arr: list[tuple[str, Any]] = []
                while j < n and blk[j] != ord("]"):
                    if blk[j] == ord("("):
                        depth = 1
                        k = j + 1
                        while k < n and depth > 0:
                            if blk[k] == 92:
                                k += 2
                                continue
                            if blk[k] == ord("("):
                                depth += 1
                            elif blk[k] == ord(")"):
                                depth -= 1
                            k += 1
                        arr.append(("STR", blk[j + 1 : k - 1]))
                        j = k
                    elif blk[j] in b"-+0123456789.":
                        k = j
                        while k < n and blk[k] in b"-+0123456789.":
                            k += 1
                        try:
                            arr.append(("NUM", float(blk[j:k])))
                        except ValueError:
                            pass
                        j = k
                    else:
                        j += 1
                tokens.append(("ARR", arr))
                i = j + 1
            else:
                j = i
                while j < n and blk[j] not in b" \t\r\n\f()[]/<>":
                    j += 1
                if j == i:
                    j += 1
                tokens.append(("OP", blk[i:j]))
                i = j

        last_y: float | None = None
        for idx, (kind, val) in enumerate(tokens):
            if kind == "OP" and val in (b"Tj", b"'", b'"'):
                if val in (b"'", b'"') and cur:
                    lines.append("".join(cur))
                    cur = []
                if idx > 0 and tokens[idx - 1][0] == "STR":
                    cur.append(_unescape_pdf_literal(tokens[idx - 1][1]))
            elif kind == "OP" and val == b"TJ":
                if idx > 0 and tokens[idx - 1][0] == "ARR":
                    for ak, av in tokens[idx - 1][1]:
                        if ak == "STR":
                            cur.append(_unescape_pdf_literal(av))
                        elif ak == "NUM" and av < -180:
                            cur.append(" ")
            elif kind == "OP" and val == b"T*":
                if cur:
                    lines.append("".join(cur))
                    cur = []
            elif kind == "OP" and val in (b"Td", b"TD"):
                # tx ty Td: only treat as line break when vertical shift ty != 0
                ty = None
                if idx >= 1 and tokens[idx - 1][0] == "OP":
                    try:
                        ty = float(tokens[idx - 1][1])
                    except ValueError:
                        ty = None
                if ty is None or abs(ty) > 1.0:
                    if cur:
                        lines.append("".join(cur))
                        cur = []
            elif kind == "OP" and val == b"Tm":
                # a b c d e f Tm: f is the baseline y coordinate
                fy = None
                if idx >= 1 and tokens[idx - 1][0] == "OP":
                    try:
                        fy = float(tokens[idx - 1][1])
                    except ValueError:
                        fy = None
                if fy is None or (last_y is not None and abs(fy - last_y) > 1.0):
                    if cur:
                        lines.append("".join(cur))
                        cur = []
                if fy is not None:
                    last_y = fy
        if cur:
            lines.append("".join(cur))
            cur = []
    return "\n".join(lines)


def extract_pdf_text_pages(pdf_bytes: bytes) -> list[str]:
    """Extract per-page text strings from a text-layer PDF using stdlib only."""
    objs = parse_pdf_objects(pdf_bytes)
    page_ids = _ordered_page_ids(objs)
    pages_txt: list[str] = []
    for pid in page_ids:
        body = objs[pid]
        cm_arr = re.search(rb"/Contents\s*\[(.*?)\]", body, re.DOTALL)
        if cm_arr:
            cids = [int(x) for x in re.findall(rb"(\d+)\s+\d+\s+R", cm_arr.group(1))]
        else:
            cm_one = re.search(rb"/Contents\s+(\d+)\s+\d+\s+R", body)
            cids = [int(cm_one.group(1))] if cm_one else []
        stream = b"\n".join(_decode_stream(objs[cid]) for cid in cids)
        pages_txt.append(_extract_text_from_content_stream(stream))
    return pages_txt


def _normalize_pdf_prose(text: str) -> str:
    """Normalize PDF line breaks and runs of whitespace into clean prose."""
    return re.sub(r"\s+", " ", text).strip()


def audit_basicinfo_pdf(pdf_bytes: bytes) -> dict[str, Any]:
    """Audit a GLSS1/GLSS2 joint Basic Information Document PDF text layer."""
    pages = extract_pdf_text_pages(pdf_bytes)
    norm_pages = [_normalize_pdf_prose(p) for p in pages]
    p3 = norm_pages[2] if len(norm_pages) >= 3 else ""
    section_2_1_text = " ".join(norm_pages[2:10])  # PDF pp. 3..10 cover §1 and §2.1

    repeated_phrase = (
        "In 1988-89 the household, community and price questionnaires were repeated"
    )
    has_repeated_quote = bool(
        re.search(
            r"In\s+1988-89\s+the\s+household,\s+community\s+and\s+price\s+questionnaires\s+were\s+repeated",
            p3,
            re.IGNORECASE,
        )
    )
    has_0bc_1988_only = bool(
        re.search(
            r"Section\s+0B\s+and\s+0C\s+are\s+only\s+available\s+for\s+1988-89",
            section_2_1_text,
            re.IGNORECASE,
        )
    )
    has_17abc_1988_only = bool(
        re.search(
            r"Section\s+17\s+COGNITIVE\s+SKILLS\s+TESTS\s*\(1988-89\s+ONLY\)",
            section_2_1_text,
            re.IGNORECASE,
        )
    )
    has_12a_12b = bool(
        re.search(r"12A\s+FOOD\s+EXPENSES", section_2_1_text, re.IGNORECASE)
        and re.search(
            r"12B\s+CONSUMPTION\s+OF\s+HOME\s+PRODUCTION",
            section_2_1_text,
            re.IGNORECASE,
        )
    )

    sec_re = re.compile(
        r"\b(0[ABC]|1[ABC]|2[AB]|3II|3I|4|5[A-H]|6|7|8|9[A-K]|10[A-D]|11[A-D]|"
        r"12[AB]|13[AB]|14[AB]|15[ABC]|16[AB]|17[ABC])\b"
    )
    found_sections = sorted(
        set(sec_re.findall(section_2_1_text)),
        key=lambda s: BID_HOUSEHOLD_SECTIONS.index(s)
        if s in BID_HOUSEHOLD_SECTIONS
        else 999,
    )
    missing_sections = [
        s for s in BID_HOUSEHOLD_SECTIONS if s not in set(found_sections)
    ]

    fs_re = re.compile(
        # ``Food Insecurity`` (the GLSS7 module header) and hyphenated line breaks
        r"food[\s-]*(?:in)?[\s-]*secur|hungr|hunger|food\s+adequa|skip\w*\s+meal|ran\s+out\s+of\s+food|"
        r"enough\s+food|famine|starv",
        re.IGNORECASE,
    )
    sec21_fs_hits = fs_re.findall(section_2_1_text)
    full_doc_fs_pages = [
        i + 1 for i, txt in enumerate(norm_pages) if fs_re.search(txt)
    ]

    return {
        "page_count": len(pages),
        "edition_cover": norm_pages[0] if norm_pages else "",
        "p3_has_repeated_quote": has_repeated_quote,
        "expected_repeated_phrase": repeated_phrase,
        "flags_0b_0c_1988_only": has_0bc_1988_only,
        "flags_17a_17c_1988_only": has_17abc_1988_only,
        "describes_12a_12b_food_expenses_and_home_production": has_12a_12b,
        "section_2_1_sections_found": found_sections,
        "section_2_1_sections_missing": missing_sections,
        "section_2_1_food_security_hits": sec21_fs_hits,
        "full_document_food_security_keyword_pages": full_doc_fs_pages,
    }


def audit_held_basicinfo_pdfs() -> dict[str, dict[str, Any]]:
    """Audit both held joint Basic Information Document PDFs."""
    out: dict[str, dict[str, Any]] = {}
    for wave, rel in (
        (GLSS1_WAVE, GLSS1_BASICINFO_REL),
        (GLSS2_WAVE, GLSS2_BASICINFO_REL),
    ):
        raw = resolve_dvc_tracked_blob(rel).read_bytes()
        out[wave] = audit_basicinfo_pdf(raw)
    return out


# ---------------------------------------------------------------------------
# Fixed-format .DCT dictionary parser & cross-wave variable-name auditor
# ---------------------------------------------------------------------------
def parse_dct_text(text: str) -> dict[str, Any]:
    """Parse a GLSS1/GLSS2 fixed-format ASCII ``.DCT`` dictionary."""
    variables: list[dict[str, Any]] = []
    unparsed: list[str] = []
    in_vars = False
    for raw_line in text.splitlines():
        line = raw_line.strip().strip("\x00")
        if not line:
            continue
        low = line.lower()
        if low == "variables":
            in_vars = True
            continue
        if low == "endvars":
            in_vars = False
            continue
        if not in_vars:
            if low not in ("dictionary", "parmfile=ascii"):
                unparsed.append(line)
            continue
        parts = line.split()
        if len(parts) >= 4 and parts[0].isdigit() and parts[1].isdigit():
            label = " ".join(parts[4:]).strip()
            variables.append(
                {
                    "start_col": int(parts[0]),
                    "width": int(parts[1]),
                    "dtype": parts[2],
                    "name": parts[3],
                    "label": label,
                }
            )
        else:
            unparsed.append(line)

    n_labelled = sum(1 for v in variables if v["label"])
    return {
        "n_vars": len(variables),
        "n_labelled_vars": n_labelled,
        "var_names": [v["name"] for v in variables],
        "variables": variables,
        "unparsed_lines": unparsed,
    }


def audit_dct_corpus(
    dcts_1987: Mapping[str, str], dcts_1988: Mapping[str, str]
) -> dict[str, Any]:
    """Sweep and cross-compare all ``.DCT`` dictionaries for 1987-88 and 1988-89."""
    parsed_87 = {name: parse_dct_text(txt) for name, txt in sorted(dcts_1987.items())}
    parsed_88 = {name: parse_dct_text(txt) for name, txt in sorted(dcts_1988.items())}

    names_87 = set(parsed_87)
    names_88 = set(parsed_88)
    shared = sorted(names_87 & names_88)
    only_87 = sorted(names_87 - names_88)
    only_88 = sorted(names_88 - names_87)

    shared_y = [f for f in shared if f.upper().startswith("Y")]
    only_88_y = [f for f in only_88 if f.upper().startswith("Y")]
    only_88_non_y = [f for f in only_88 if not f.upper().startswith("Y")]

    shared_y_added_in_88: dict[str, list[str]] = {}
    shared_y_only_in_87_non_uniqueid: dict[str, list[str]] = {}
    for fname in shared_y:
        v87 = set(parsed_87[fname]["var_names"])
        v88 = set(parsed_88[fname]["var_names"])
        added = sorted(v88 - v87)
        if added:
            shared_y_added_in_88[fname] = added
        dropped = sorted(v for v in (v87 - v88) if v != "UNIQUEID")
        if dropped:
            shared_y_only_in_87_non_uniqueid[fname] = dropped

    def _sweep_wave(parsed: Mapping[str, dict[str, Any]]) -> dict[str, Any]:
        all_hits: list[dict[str, str]] = []
        unclassified: list[dict[str, str]] = []
        total_vars = 0
        total_labelled = 0
        for fname, info in sorted(parsed.items()):
            total_vars += info["n_vars"]
            total_labelled += info["n_labelled_vars"]
            for v in info["variables"]:
                vname = v["name"]
                vlabel = v["label"]
                if FOOD_SECURITY_DCT_PATTERN.search(vname) or (
                    vlabel and FOOD_SECURITY_DCT_PATTERN.search(vlabel)
                ):
                    key = (fname, vname)
                    # The allow-list was reviewed on name-only dictionaries, so
                    # a variable that has since gained a label is not exempt.
                    reason = "" if vlabel else BENIGN_DCT_SUBSTRING_HITS.get(key, "")
                    hit = {
                        "file": fname,
                        "var": vname,
                        "label": vlabel,
                        "classification": reason or "UNCLASSIFIED_CANDIDATE",
                    }
                    all_hits.append(hit)
                    if not reason:
                        unclassified.append(hit)
        return {
            "n_files": len(parsed),
            "n_vars": total_vars,
            "n_labelled_vars": total_labelled,
            "files_without_vars": [f for f, i in sorted(parsed.items()) if not i["n_vars"]],
            "files_with_unparsed_lines": [
                f for f, i in sorted(parsed.items()) if i["unparsed_lines"]
            ],
            "substring_hits": all_hits,
            "unclassified_candidates": unclassified,
        }

    sweep_87 = _sweep_wave(parsed_87)
    sweep_88 = _sweep_wave(parsed_88)

    return {
        "1987-88": sweep_87,
        "1988-89": sweep_88,
        "shared_dct_count": len(shared),
        "only_1987_dcts": only_87,
        "only_1988_dcts": only_88,
        "shared_y_dct_count": len(shared_y),
        "only_1988_y_dcts": only_88_y,
        "only_1988_non_y_dcts": only_88_non_y,
        "only_1988_y_matches_bid_list": set(only_88_y) == EXPECTED_1988_ONLY_Y_DCTS,
        "shared_y_vars_added_in_1988": shared_y_added_in_88,
        "shared_y_vars_only_in_1987_non_uniqueid": shared_y_only_in_87_non_uniqueid,
        "only_1988_y_var_lists": {
            f: parsed_88[f]["var_names"] for f in only_88_y
        },
        "omitted_scan_submodule_dcts": {
            spec["dct_file"]: {
                wave: (
                    parsed_87[spec["dct_file"]]["var_names"]
                    if wave == GLSS1_WAVE and spec["dct_file"] in parsed_87
                    else (
                        parsed_88[spec["dct_file"]]["var_names"]
                        if wave == GLSS2_WAVE and spec["dct_file"] in parsed_88
                        else None
                    )
                )
                for wave in (GLSS1_WAVE, GLSS2_WAVE)
            }
            for spec in OMITTED_SCAN_SUBMODULES
        },
    }


def audit_held_dct_corpus() -> dict[str, Any]:
    """Load all 77 (1987-88) and 93 (1988-89) L1 ``.DCT`` files and audit them."""
    ghana_root = countries_root() / "GhanaLSS"
    loaded: dict[str, dict[str, str]] = {GLSS1_WAVE: {}, GLSS2_WAVE: {}}
    for wave in (GLSS1_WAVE, GLSS2_WAVE):
        data_dir = ghana_root / wave / "Data"
        for sidecar in sorted(data_dir.glob("*.DCT.dvc")):
            fname = sidecar.name[:-4]
            blob = resolve_dvc_tracked_blob(f"{wave}/Data/{fname}")
            loaded[wave][fname] = blob.read_text(encoding="utf-8")
    return audit_dct_corpus(loaded[GLSS1_WAVE], loaded[GLSS2_WAVE])


# ---------------------------------------------------------------------------
# Which checks passed (never mutates .coder/coverage/)
# ---------------------------------------------------------------------------
def _wave_checks(
    wave: str,
    pdf_audit: Mapping[str, Any],
    dct_audit: Mapping[str, Any],
    basicinfo_audit: Mapping[str, Mapping[str, Any]],
    scan_inventory: tuple[ScanPageEntry, ...],
) -> dict[str, bool]:
    """One wave's checks.  A result that is missing from an audit is a failure."""
    prefix = "glss1" if wave == GLSS1_WAVE else "glss2"
    sweep = dct_audit.get(wave, {})
    bid = basicinfo_audit.get(wave, {})
    not_in_wave = {"0B", "0C", "17A", "17B", "17C"} if wave == GLSS1_WAVE else set()
    on_scan = {code for page in scan_inventory for code in page.section_codes}
    omitted_dcts = dct_audit.get("omitted_scan_submodule_dcts", {})
    return {
        "scan_inventory_is_pages_1_to_78_in_order": (
            [p.pdf_page for p in scan_inventory]
            == list(range(1, EXPECTED_SCAN_PAGE_COUNT + 1))
        ),
        "scan_is_the_edition_inventoried": (
            pdf_audit.get(f"{prefix}_page_count") == EXPECTED_SCAN_PAGE_COUNT
            and pdf_audit.get(f"{prefix}_scan_pixel_digest") == REVIEWED_SCAN_PIXEL_DIGEST
        ),
        "scan_shows_no_food_security_item": (
            len(scan_inventory) > 0
            and not any(p.food_security_item for p in scan_inventory)
        ),
        "scan_covers_every_section": (
            set(BID_HOUSEHOLD_SECTIONS) - not_in_wave <= on_scan
        ),
        "omitted_submodules_have_expected_dcts": all(
            set(spec["dct_substantive_vars"])
            <= set((omitted_dcts.get(spec["dct_file"]) or {}).get(wave) or ())
            for spec in OMITTED_SCAN_SUBMODULES
            if wave in spec["waves"]
        ),
        "every_dct_swept_and_parsed": (
            sweep.get("n_files") == EXPECTED_DCT_FILE_COUNTS[wave]
            and sweep.get("files_without_vars") == []
            and sweep.get("files_with_unparsed_lines") == []
        ),
        "dct_names_show_no_candidate": sweep.get("unclassified_candidates") == [],
        "dct_variables_are_labelled": (
            sweep.get("n_vars", 0) > 0
            and sweep.get("n_labelled_vars") == sweep.get("n_vars")
        ),
        "bid_lists_every_section_and_no_food_security": (
            bid.get("section_2_1_food_security_hits") == []
            and bid.get("section_2_1_sections_missing") == []
        ),
    }


def evaluate_food_security_c4_verdicts(
    pdf_audit: Mapping[str, Any],
    dct_audit: Mapping[str, Any],
    basicinfo_audit: Mapping[str, Mapping[str, Any]],
    scan_inventory: tuple[ScanPageEntry, ...] = GLSS12_SCAN_PAGE_INVENTORY,
) -> dict[str, Any]:
    """Say which GH #1131 checks passed; ``unsure`` unless every one of them did.

    On the held files both waves are ``unsure``.  ``docs/guide/coverage.md``:
    "A check you *cannot* run makes the verdict ``unsure``", and there C1 cannot
    run on dictionaries without labels, and C4 has read a form with sub-modules
    missing.  Whether names-only C1 plus the BID's module list is enough to close
    a wave is the maintainer's decision, not this function's.

    ``1988-89`` can never be better than ``unsure`` here: its PDF is the 1987-88
    scan, so C4 reaches it only through the BID's "repeated".  C2 (the sibling
    wave) is recorded in ``absent_verdicts.csv`` and is not re-run.
    """
    args = (pdf_audit, dct_audit, basicinfo_audit, scan_inventory)
    checks_87 = _wave_checks(GLSS1_WAVE, *args)
    checks_88 = _wave_checks(GLSS2_WAVE, *args)
    bid_88 = basicinfo_audit.get(GLSS2_WAVE, {})
    checks_88 |= {
        "bid_says_questionnaires_were_repeated": bool(bid_88.get("p3_has_repeated_quote")),
        "bid_flags_the_1988_only_sections": (
            bool(bid_88.get("flags_0b_0c_1988_only"))
            and bool(bid_88.get("flags_17a_17c_1988_only"))
        ),
        "only_1988_dcts_match_the_bid": bool(dct_audit.get("only_1988_y_matches_bid_list")),
        "no_variable_name_added_to_shared_dcts": (
            dct_audit.get("shared_y_vars_added_in_1988") == {}
        ),
        "independent_1988_form_was_read": False,
    }

    def _report(wave: str, checks: Mapping[str, bool]) -> dict[str, Any]:
        failed = [name for name, ok in checks.items() if not ok]
        return {
            "checks": dict(checks),
            "failed_checks": failed,
            "recommended_verdict": "unsure" if failed else "not-asked",
            "omitted_scan_submodules": [
                spec["section"] for spec in OMITTED_SCAN_SUBMODULES if wave in spec["waves"]
            ],
        }

    return {
        GLSS1_WAVE: {
            **_report(GLSS1_WAVE, checks_87),
            "nearest_non_fies_item": "Section 9D4 Q55 (PDF p. 50, Y09D4C.DCT: crop storage for home consumption)",
        },
        GLSS2_WAVE: {
            **_report(GLSS2_WAVE, checks_88),
            "shipped_pdf_is_republished_78_page_scan": bool(
                pdf_audit.get("all_pages_stream_and_pixel_identical")
            ),
        },
    }


def run_full_c4_audit() -> dict[str, Any]:
    """Execute the complete held-data GH #1131 audit end-to-end (read-only)."""
    pdf_audit = audit_held_questionnaire_pdfs()
    dct_audit = audit_held_dct_corpus()
    basicinfo_audit = audit_held_basicinfo_pdfs()
    verdicts = evaluate_food_security_c4_verdicts(
        pdf_audit=pdf_audit,
        dct_audit=dct_audit,
        basicinfo_audit=basicinfo_audit,
    )
    return {
        "questionnaire_pdf_identity": pdf_audit,
        "dct_corpus_audit": dct_audit,
        "basicinfo_audit": basicinfo_audit,
        "scan_page_count": len(GLSS12_SCAN_PAGE_INVENTORY),
        "omitted_scan_submodules": list(OMITTED_SCAN_SUBMODULES),
        "verdict_evaluation": verdicts,
    }
