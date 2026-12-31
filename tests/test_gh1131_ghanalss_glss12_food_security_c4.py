"""GhanaLSS 1987-88 & 1988-89 food_security C4 re-check audit (GH #1131).

Offline tests exercise the pure-Python PDF CCITT/ObjStm parser, synthetic
text-layer Basic Information Document extractor, ``.DCT`` corpus auditor,
78-page scan inventory invariants, the per-check verdict rule, coverage CSV
integrity, and zero build-fingerprint coupling without touching S3 or real
microdata household identifiers.

``TestHeldData`` verifies the actual held ``GhanaLSS/1987-88`` and ``1988-89``
L1 questionnaire PDFs (78/78 stream & decoded-pixel identity), all 170 ``.DCT``
dictionaries (77 + 93), and both joint Basic Information Document PDFs.
"""
from __future__ import annotations

import copy
import dataclasses
import io
import struct
import warnings
import zlib

import pytest
from PIL import Image

from lsms_library import _build_registry
from lsms_library import _ghanalss_glss12_food_security_c4_audit as audit
from lsms_library import coverage_matrix as cov


def _make_synthetic_ccitt_stream(width: int, height: int, pattern: bytes) -> bytes:
    """Encode a 1-bit PIL image as a raw CCITT Group-4 strip via Pillow TIFF."""
    img = Image.frombytes("1", (width, height), pattern)
    buf = io.BytesIO()
    img.save(buf, format="TIFF", compression="group4")
    tiff = buf.getvalue()
    # Parse minimal little-endian TIFF IFD to grab StripOffsets (273) & StripByteCounts (279)
    assert tiff[:2] == b"II"
    ifd_off = struct.unpack("<I", tiff[4:8])[0]
    n_entries = struct.unpack("<H", tiff[ifd_off : ifd_off + 2])[0]
    strip_off = strip_len = 0
    for i in range(n_entries):
        base = ifd_off + 2 + 12 * i
        tag, typ, _cnt, val = struct.unpack("<HHII", tiff[base : base + 12])
        if typ == 3:
            val &= 0xFFFF
        if tag == 273:
            strip_off = val
        elif tag == 279:
            strip_len = val
    assert strip_off > 0 and strip_len > 0
    return tiff[strip_off : strip_off + strip_len]


def _make_synthetic_ccitt_pdf(
    pages_spec: list[tuple[int, int, bytes]],
    *,
    creation_date: str = "D:20110802143944-04'00'",
    bookmark_title: str = "SYN_BOOKMARK",
    use_objstm_for_info: bool = True,
) -> bytes:
    """Build a valid multi-page CCITT Group-4 PDF (with optional /ObjStm)."""
    objs: dict[int, bytes] = {}
    kid_refs: list[bytes] = []
    next_oid = 3
    for idx, (w, h, raw_ccitt) in enumerate(pages_spec, start=1):
        img_oid = next_oid
        page_oid = next_oid + 1
        next_oid += 2
        objs[img_oid] = (
            f"<</Type/XObject/Subtype/Image/Width {w}/Height {h}"
            f"/BitsPerComponent 1/Filter/CCITTFaxDecode"
            f"/DecodeParms<</K -1/Columns {w}/Rows {h}/BlackIs1 false>>"
            f"/Length {len(raw_ccitt)}>>stream\n"
        ).encode("ascii") + raw_ccitt + b"\nendstream"
        objs[page_oid] = (
            f"<</Type/Page/Parent 2 0 R/Resources<</XObject<</Im{idx} {img_oid} 0 R>>>>>>"
        ).encode("ascii")
        kid_refs.append(f"{page_oid} 0 R".encode("ascii"))

    objs[1] = b"<</Type/Catalog/Pages 2 0 R>>"
    objs[2] = b"<</Type/Pages/Count " + str(len(pages_spec)).encode("ascii") + b"/Kids[" + b" ".join(kid_refs) + b"]>>"

    info_body = (
        f"<</CreationDate({creation_date})/Producer(Synthetic)/Title(Test)>>"
    ).encode("ascii")
    bm_body = f"<</Parent 99 0 R/Title({bookmark_title})>>".encode("ascii")
    if use_objstm_for_info:
        # Pack oid 428 (Info) and oid 242 (Bookmark) inside a Flate /ObjStm
        hdr = f"428 0 242 {len(info_body)} ".encode("ascii")
        payload = zlib.compress(hdr + info_body + bm_body)
        objs[232] = (
            f"<</Type/ObjStm/N 2/First {len(hdr)}/Filter/FlateDecode/Length {len(payload)}>>stream\n"
        ).encode("ascii") + payload + b"\nendstream"
    else:
        objs[428] = info_body
        objs[242] = bm_body

    parts = [b"%PDF-1.6\n"]
    for oid in sorted(objs):
        parts.append(f"{oid} 0 obj\n".encode("ascii") + objs[oid] + b"\nendobj\n")
    parts.append(b"%%EOF\n")
    return b"".join(parts)


def _make_synthetic_text_pdf(page_texts: list[str]) -> bytes:
    """Build a minimal FlateDecode text-layer PDF for testing Basicinfo extraction."""
    objs: dict[int, bytes] = {}
    kid_refs: list[bytes] = []
    next_oid = 3
    for txt in page_texts:
        c_oid = next_oid
        p_oid = next_oid + 1
        next_oid += 2
        lines = []
        for line in txt.splitlines():
            escaped = line.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
            lines.append(f"({escaped}) Tj T*")
        content = ("BT /F1 10 Tf " + " ".join(lines) + " ET").encode("cp1252")
        comp = zlib.compress(content)
        objs[c_oid] = (
            f"<</Filter/FlateDecode/Length {len(comp)}>>stream\n".encode("ascii")
            + comp
            + b"\nendstream"
        )
        objs[p_oid] = (
            f"<</Type/Page/Parent 2 0 R/Contents {c_oid} 0 R/Resources<</Font<</F1 90 0 R>>>>>>"
        ).encode("ascii")
        kid_refs.append(f"{p_oid} 0 R".encode("ascii"))

    objs[1] = b"<</Type/Catalog/Pages 2 0 R>>"
    objs[2] = b"<</Type/Pages/Count " + str(len(page_texts)).encode("ascii") + b"/Kids[" + b" ".join(kid_refs) + b"]>>"
    parts = [b"%PDF-1.3\n"]
    for oid in sorted(objs):
        parts.append(f"{oid} 0 obj\n".encode("ascii") + objs[oid] + b"\nendobj\n")
    parts.append(b"%%EOF\n")
    return b"".join(parts)


def test_synthetic_ccitt_pdf_comparison_detects_container_only_vs_pixel_diff():
    w, h = 64, 32
    pat_a = bytes([0xAA] * ((w // 8) * h))
    pat_b = bytes([0x55] * ((w // 8) * h))
    s_a = _make_synthetic_ccitt_stream(w, h, pat_a)
    s_b = _make_synthetic_ccitt_stream(w, h, pat_b)

    pdf1 = _make_synthetic_ccitt_pdf(
        [(w, h, s_a), (w, h, s_b)],
        creation_date="D:20110802143944-04'00'",
        bookmark_title="GLSS1_FORM",
    )
    pdf2 = _make_synthetic_ccitt_pdf(
        [(w, h, s_a), (w, h, s_b)],
        creation_date="D:20110803114313-04'00'",
        bookmark_title="l",
    )
    same = audit.compare_questionnaire_pdfs(pdf1, pdf2)
    assert same["file_bytes_equal"] is False
    assert same["glss1_page_count"] == 2
    assert same["glss2_page_count"] == 2
    assert same["glss1_font_count"] == 0
    assert same["glss2_font_count"] == 0
    assert same["identical_stream_pages"] == 2
    assert same["identical_pixel_pages"] == 2
    assert same["all_pages_stream_and_pixel_identical"] is True
    assert same["only_container_metadata_diffs"] is True
    assert {d["kind"] for d in same["differing_objects"]} == {
        "object_stream_wrapper",
        "info_dict",
        "outline_bookmark",
    }

    # Flip page 2 pixels -> comparison must flag page 2 stream + pixel diff
    pdf3 = _make_synthetic_ccitt_pdf([(w, h, s_a), (w, h, s_a)])
    diff = audit.compare_questionnaire_pdfs(pdf1, pdf3)
    assert diff["all_pages_stream_and_pixel_identical"] is False
    assert diff["stream_diff_pages"] == [2]
    assert diff["pixel_diff_pages"] == [2]
    assert diff["only_container_metadata_diffs"] is False


def test_synthetic_basicinfo_text_extraction_and_section_check():
    p1 = "Ghana Living Standards Survey (GLSS), 1987-88 and 1988-89\nBasic Information\nAugust, 1993"
    p2 = "Table of Contents"
    p3 = (
        "1. Overview\n"
        "In 1988-89 the household, community and price questionnaires were repeated.\n"
        "2.1 Household Questionnaire"
    )
    p4 = (
        "0A HOUSEHOLD HEAD 0B SUMMARY OF SURVEY RESULTS 0C OBSERVATIONS AND COMMENTS\n"
        "Section 0B and 0C are only available for 1988-89.\n"
        "1A 1B 1C 2A 2B 3I 3II 4 5A 5B 5C 5D 5E 5F 5G 5H 6 7 8\n"
        "9A 9B 9C 9D 9E 9F 9G 9H 9I 9J 9K 10A 10B 10C 10D 11A 11B 11C 11D\n"
        "12A FOOD EXPENSES\n12B CONSUMPTION OF HOME PRODUCTION\n"
        "13A 13B 14A 14B 15A 15B 15C 16A 16B\n"
        "Section 17 COGNITIVE SKILLS TESTS (1988-89 ONLY)\n17A 17B 17C"
    )
    p11 = "Appendix D: Alderman, Incomes and Food Security in Ghana."
    raw_pdf = _make_synthetic_text_pdf([p1, p2, p3, p4, "", "", "", "", "", "", p11])
    res = audit.audit_basicinfo_pdf(raw_pdf)

    assert res["page_count"] == 11
    assert res["p3_has_repeated_quote"] is True
    assert res["flags_0b_0c_1988_only"] is True
    assert res["flags_17a_17c_1988_only"] is True
    assert res["describes_12a_12b_food_expenses_and_home_production"] is True
    assert res["section_2_1_sections_missing"] == []
    assert res["section_2_1_food_security_hits"] == []
    assert res["full_document_food_security_keyword_pages"] == [11]


def test_synthetic_dct_corpus_detects_clean_parity_and_flags_new_or_hunger_vars():
    y12a_87 = (
        "dictionary\nparmfile=ascii\nvariables\n"
        "  1 12 R HID\n 14 12 R FOODCD\n 27 12 R CFOODBLV\n 40 12 R UNIQUEID\n"
        "endvars\n"
    )
    y12a_88 = (
        "dictionary\nparmfile=ascii\nvariables\n"
        "  1 12 R HID\n 14 12 R FOODCD\n 27 12 R CFOODBLV\n"
        "endvars\n"
    )
    y00b_88 = "dictionary\nparmfile=ascii\nvariables\n 1 12 R HID\n 14 12 R SECTION\nendvars\n"
    y00c_88 = "dictionary\nparmfile=ascii\nvariables\n 1 12 R HID\n 14 12 R C12B\nendvars\n"
    y17_88 = "dictionary\nparmfile=ascii\nvariables\n 1 12 R HID\n 14 12 R RAVEN\nendvars\n"

    clean = audit.audit_dct_corpus(
        {"Y12A.DCT": y12a_87},
        {
            "Y12A.DCT": y12a_88,
            "Y00B.DCT": y00b_88,
            "Y00C.DCT": y00c_88,
            "Y17A.DCT": y17_88,
            "Y17B.DCT": y17_88,
            "Y17C.DCT": y17_88,
        },
    )
    assert clean["1987-88"]["n_labelled_vars"] == 0
    assert clean["1988-89"]["n_labelled_vars"] == 0
    assert clean["only_1988_y_matches_bid_list"] is True
    assert clean["shared_y_vars_added_in_1988"] == {}
    assert clean["1987-88"]["unclassified_candidates"] == []
    assert clean["1988-89"]["unclassified_candidates"] == []

    # Inject a hunger variable -> must flag as unclassified candidate AND shared added var
    y12a_88_hunger = y12a_88.replace("endvars", " 40 12 R HUNGRY12\nendvars")
    dirty = audit.audit_dct_corpus(
        {"Y12A.DCT": y12a_87},
        {"Y12A.DCT": y12a_88_hunger},
    )
    assert dirty["shared_y_vars_added_in_1988"] == {"Y12A.DCT": ["HUNGRY12"]}
    assert len(dirty["1988-89"]["unclassified_candidates"]) == 1
    assert dirty["1988-89"]["unclassified_candidates"][0]["var"] == "HUNGRY12"

    # A variable cleared by name is a candidate again once it carries a label.
    relabelled = audit.audit_dct_corpus(
        {"Y12A.DCT": y12a_87.replace("R FOODCD", "R FOODCD Went without food")}, {}
    )
    assert [c["var"] for c in relabelled["1987-88"]["unclassified_candidates"]] == ["FOODCD"]

    # A line the parser cannot read, and a dictionary with no variables, are reported.
    broken = audit.audit_dct_corpus(
        {
            "Y12A.DCT": y12a_87.replace("endvars", " 53 HUNGRY\nendvars"),
            "Y14B.DCT": "dictionary\nvariables\nendvars\n",
        },
        {},
    )
    assert broken["1987-88"]["files_with_unparsed_lines"] == ["Y12A.DCT"]
    assert broken["1987-88"]["files_without_vars"] == ["Y14B.DCT"]


@pytest.mark.parametrize(
    "heading, hit",
    [
        ("Section 9C Household Food Insecurity", True),  # GLSS7's own module header
        ("9C FOOD SECURITY", True),
        ("9C FOOD IN-\nSECURITY", True),
        ("12A FOOD EXPENSES", False),
        ("5B SOCIAL SECURITY", False),
    ],
)
def test_basicinfo_search_finds_a_food_security_heading(heading, hit):
    raw = _make_synthetic_text_pdf(["cover", "contents", "2.1 Household Questionnaire", heading])
    assert bool(audit.audit_basicinfo_pdf(raw)["section_2_1_food_security_hits"]) is hit


def test_scan_inventory_covers_all_78_pages_and_documents_omitted_submodules():
    inv = audit.GLSS12_SCAN_PAGE_INVENTORY
    assert len(inv) == 78
    assert [p.pdf_page for p in inv] == list(range(1, 79))
    assert all(not p.food_security_item for p in inv)
    assert [p.pdf_page for p in inv if p.orientation == "portrait_rotated"] == [
        74, 75, 76, 77, 78
    ]
    assert {s["section"] for s in audit.OMITTED_SCAN_SUBMODULES} == {"14B", "16B", "17B"}
    # Section 1A bound at pp. 38-39; 9D4 Q55 crop storage documented at p. 50
    by_page = {p.pdf_page: p for p in inv}
    assert by_page[38].block_id == "1A1"
    assert by_page[39].block_id == "1A2"
    assert "Y09D4C.DCT" in by_page[50].note
    assert "GLSY2.Y17A" in by_page[77].title
    assert "GLSY2.17C" in by_page[78].title


def _complete_evidence() -> dict:
    """Invented evidence that passes every GLSS1 check.  The held files do not."""
    digest = audit.REVIEWED_SCAN_PIXEL_DIGEST
    sweep = {
        "n_vars": 10,
        "n_labelled_vars": 10,
        "files_without_vars": [],
        "files_with_unparsed_lines": [],
        "unclassified_candidates": [],
    }
    bid = {
        "p3_has_repeated_quote": True,
        "flags_0b_0c_1988_only": True,
        "flags_17a_17c_1988_only": True,
        "section_2_1_food_security_hits": [],
        "section_2_1_sections_missing": [],
    }
    # Put the sections the real booklet omits onto three of its divider pages.
    spare = iter(["14B", "16B", "17B"])
    pages = tuple(
        dataclasses.replace(p, section=next(spare, p.section)) if p.section == "Divider" else p
        for p in audit.GLSS12_SCAN_PAGE_INVENTORY
    )
    return {
        "pdf_audit": {
            "glss1_page_count": 78,
            "glss2_page_count": 78,
            "glss1_scan_pixel_digest": digest,
            "glss2_scan_pixel_digest": digest,
            "all_pages_stream_and_pixel_identical": True,
        },
        "dct_audit": {
            "1987-88": {**sweep, "n_files": 77},
            "1988-89": {**sweep, "n_files": 93},
            "only_1988_y_matches_bid_list": True,
            "shared_y_vars_added_in_1988": {},
            "omitted_scan_submodule_dcts": {
                spec["dct_file"]: {w: list(spec["dct_substantive_vars"]) for w in spec["waves"]}
                for spec in audit.OMITTED_SCAN_SUBMODULES
            },
        },
        "basicinfo_audit": {"1987-88": dict(bid), "1988-89": dict(bid)},
        "scan_inventory": pages,
    }


def test_verdict_needs_every_check_and_1988_is_never_closed():
    res = audit.evaluate_food_security_c4_verdicts(**_complete_evidence())
    assert res["1987-88"]["failed_checks"] == []
    assert res["1987-88"]["recommended_verdict"] == "not-asked"
    # The 1988-89 PDF is the 1987-88 scan, so no input makes this wave better.
    assert res["1988-89"]["failed_checks"] == ["independent_1988_form_was_read"]
    assert res["1988-89"]["recommended_verdict"] == "unsure"


def _set(*path, value):
    def change(ev):
        node = ev
        for key in path[:-1]:
            node = node[key]
        node[path[-1]] = value
    return change


def _drop(*path):
    def change(ev):
        node = ev
        for key in path[:-1]:
            node = node[key]
        del node[path[-1]]
    return change


def _pages(edit):
    def change(ev):
        ev["scan_inventory"] = edit(ev["scan_inventory"])
    return change


_ORDER = "scan_inventory_is_pages_1_to_78_in_order"
_EDITION = "scan_is_the_edition_inventoried"
_SWEPT = "every_dct_swept_and_parsed"
_GAPS = "omitted_submodules_have_expected_dcts"
_BID = "bid_lists_every_section_and_no_food_security"


@pytest.mark.parametrize(
    "change, failed",
    [
        # 78 entries, one page twice and one page never
        (_pages(lambda p: p[:5] + (p[4],) + p[6:]), _ORDER),
        (_pages(lambda p: p[::-1]), _ORDER),
        # A different scan that also has 78 pages
        (_set("pdf_audit", "glss1_scan_pixel_digest", value="0" * 16), _EDITION),
        (_set("pdf_audit", "glss1_page_count", value=77), _EDITION),
        (_drop("pdf_audit", "glss1_scan_pixel_digest"), _EDITION),
        (
            _pages(lambda p: p[:-1] + (dataclasses.replace(p[-1], food_security_item=True),)),
            "scan_shows_no_food_security_item",
        ),
        (
            _pages(lambda p: tuple(
                dataclasses.replace(e, section="Divider") if e.section == "14B" else e for e in p
            )),
            "scan_covers_every_section",
        ),
        (_set("dct_audit", "1987-88", "n_files", value=76), _SWEPT),
        (_set("dct_audit", "1987-88", "files_without_vars", value=["Y12A.DCT"]), _SWEPT),
        (_set("dct_audit", "1987-88", "files_with_unparsed_lines", value=["Y12A.DCT"]), _SWEPT),
        (
            _set("dct_audit", "1987-88", "unclassified_candidates", value=[{"var": "HUNGRY"}]),
            "dct_names_show_no_candidate",
        ),
        (_set("dct_audit", "1987-88", "n_labelled_vars", value=0), "dct_variables_are_labelled"),
        (_drop("dct_audit", "omitted_scan_submodule_dcts"), _GAPS),
        (_set("dct_audit", "omitted_scan_submodule_dcts", "Y14B.DCT", "1987-88", value=None), _GAPS),
        # GLSS1 is judged on its own BID, not on GLSS2's
        (_set("basicinfo_audit", "1987-88", "section_2_1_food_security_hits", value=["Food Insecur"]), _BID),
        (_set("basicinfo_audit", "1987-88", "section_2_1_sections_missing", value=["12A"]), _BID),
        (_drop("basicinfo_audit", "1987-88"), _BID),
    ],
)
def test_one_incomplete_check_makes_the_verdict_unsure(change, failed):
    evidence = copy.deepcopy(_complete_evidence())
    change(evidence)
    res = audit.evaluate_food_security_c4_verdicts(**evidence)["1987-88"]
    assert failed in res["failed_checks"]
    assert res["recommended_verdict"] == "unsure"


@pytest.mark.parametrize(
    "change, failed",
    [
        (_set("basicinfo_audit", "1988-89", "p3_has_repeated_quote", value=False),
         "bid_says_questionnaires_were_repeated"),
        (_set("basicinfo_audit", "1988-89", "flags_0b_0c_1988_only", value=False),
         "bid_flags_the_1988_only_sections"),
        (_set("dct_audit", "only_1988_y_matches_bid_list", value=False),
         "only_1988_dcts_match_the_bid"),
        (_set("dct_audit", "shared_y_vars_added_in_1988", value={"Y12A.DCT": ["NEW"]}),
         "no_variable_name_added_to_shared_dcts"),
        (_drop("dct_audit", "1988-89"), _SWEPT),
    ],
)
def test_1988_link_checks_fail_by_name(change, failed):
    evidence = copy.deepcopy(_complete_evidence())
    change(evidence)
    res = audit.evaluate_food_security_c4_verdicts(**evidence)["1988-89"]
    assert failed in res["failed_checks"]
    assert res["recommended_verdict"] == "unsure"


def test_no_evidence_at_all_is_unsure():
    res = audit.evaluate_food_security_c4_verdicts({}, {}, {}, ())
    for wave in ("1987-88", "1988-89"):
        assert res[wave]["recommended_verdict"] == "unsure"
        # No check may pass on nothing.
        assert not any(res[wave]["checks"].values())


def test_zero_build_fingerprint_coupling_and_coverage_csv_loads():
    """Guardrail: audit module must never enter any build-transform closure."""
    assert len(_build_registry._BUILD_TRANSFORMS) > 0
    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, name
        leaked = [p for p in parts if "_ghanalss_glss12_food_security_c4_audit" in p]
        assert not leaked, f"{name}: {leaked}"

    # Verify committed absent_verdicts.csv still loads cleanly without warnings
    path = cov.default_verdicts_path()
    assert path.exists()
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        verdicts = cov.load_verdicts(path)
    # Not pinned to ``unsure``: entering the maintainer's verdict must not fail here.
    assert ("GhanaLSS", "food_security", "1987-88") in verdicts
    assert ("GhanaLSS", "food_security", "1988-89") in verdicts


@pytest.mark.requires_s3
class TestHeldData:
    """Empirical GH #1131 verification against held GhanaLSS 1987-88 & 1988-89 L1 blobs."""

    def test_held_questionnaire_pdfs_78_page_stream_and_pixel_identity(self):
        res = audit.audit_held_questionnaire_pdfs()
        assert res["glss1_file_bytes"] == 4_068_606
        assert res["glss2_file_bytes"] == 4_068_588
        assert res["file_bytes_equal"] is False
        assert res["glss1_page_count"] == 78
        assert res["glss2_page_count"] == 78
        assert res["glss1_font_count"] == 0
        assert res["glss2_font_count"] == 0
        assert res["identical_stream_pages"] == 78
        assert res["identical_pixel_pages"] == 78
        assert res["identical_param_pages"] == 78
        assert res["all_pages_stream_and_pixel_identical"] is True
        assert res["total_objects_glss1"] == 435
        assert res["total_objects_glss2"] == 435
        assert len(res["differing_objects"]) == 9
        assert res["only_container_metadata_diffs"] is True
        assert res["portrait_rotated_pages"] == [74, 75, 76, 77, 78]
        assert "20110802143944" in res["glss1_info_snippet"]
        assert "20110803114313" in res["glss2_info_snippet"]

    def test_held_dct_corpus_170_files_zero_labels_and_zero_food_security_vars(self):
        res = audit.audit_held_dct_corpus()
        assert res["1987-88"]["n_files"] == 77
        assert res["1987-88"]["n_vars"] == 1608
        assert res["1987-88"]["n_labelled_vars"] == 0
        assert res["1987-88"]["unclassified_candidates"] == []

        assert res["1988-89"]["n_files"] == 93
        assert res["1988-89"]["n_vars"] == 4320
        assert res["1988-89"]["n_labelled_vars"] == 0
        assert res["1988-89"]["unclassified_candidates"] == []

        assert res["shared_dct_count"] == 76
        assert res["shared_y_dct_count"] == 71
        assert res["only_1987_dcts"] == ["ZSCORE.DCT"]
        assert res["only_1988_y_matches_bid_list"] is True
        assert res["only_1988_y_dcts"] == [
            "Y00B.DCT",
            "Y00C.DCT",
            "Y17A.DCT",
            "Y17B.DCT",
            "Y17C.DCT",
        ]
        assert res["shared_y_vars_added_in_1988"] == {}
        assert res["shared_y_vars_only_in_1987_non_uniqueid"] == {
            "Y02A.DCT": ["MOSRES2", "YRSRES2"],
            "Y16A.DCT": ["HIPI"],
            "Y16B.DCT": ["HIPI"],
        }
        # Confirm omitted-from-scan sub-module DCT schemas match BID §2.1
        assert set(res["omitted_scan_submodule_dcts"]["Y14B.DCT"]["1987-88"]) >= {
            "OINCD",
            "OTHINC",
        }
        assert set(res["omitted_scan_submodule_dcts"]["Y16B.DCT"]["1987-88"]) >= {
            "WTB",
            "HTB",
            "NOMSRB",
        }
        assert set(res["omitted_scan_submodule_dcts"]["Y17B.DCT"]["1988-89"]) >= {
            "ADVREAD",
            "ADVMATH",
        }

    def test_held_basicinfo_pdfs_quote_and_section_inventory(self):
        res = audit.audit_held_basicinfo_pdfs()
        assert res["1987-88"]["page_count"] == 60
        assert res["1988-89"]["page_count"] == 56
        for wave in ("1987-88", "1988-89"):
            b = res[wave]
            assert b["p3_has_repeated_quote"] is True
            assert b["flags_0b_0c_1988_only"] is True
            assert b["flags_17a_17c_1988_only"] is True
            assert b["describes_12a_12b_food_expenses_and_home_production"] is True
            assert b["section_2_1_sections_missing"] == []
            assert b["section_2_1_food_security_hits"] == []
            # Keyword matches appear only in Appendix D bibliography (pages > 30)
            assert all(p > 30 for p in b["full_document_food_security_keyword_pages"])

    def test_held_end_to_end_c4_verdict_evaluation(self):
        full = audit.run_full_c4_audit()
        v = full["verdict_evaluation"]
        assert full["scan_page_count"] == 78
        # Unlabelled dictionaries (C1) and the omitted sub-modules (C4) leave both
        # waves incomplete; every other check passes.
        assert v["1987-88"]["failed_checks"] == [
            "scan_covers_every_section",
            "dct_variables_are_labelled",
        ]
        assert v["1987-88"]["recommended_verdict"] == "unsure"
        assert v["1988-89"]["shipped_pdf_is_republished_78_page_scan"] is True
        assert v["1988-89"]["failed_checks"] == [
            "scan_covers_every_section",
            "dct_variables_are_labelled",
            "independent_1988_form_was_read",
        ]
        assert v["1988-89"]["recommended_verdict"] == "unsure"
