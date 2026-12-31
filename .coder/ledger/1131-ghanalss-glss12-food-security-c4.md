# Prior-Art Ledger — GH #1131 (`GhanaLSS` `1987-88` & `1988-89` `food_security` C4 Re-Check)

> Per-task ledger inheriting `.coder/ledger/STANDING.md` (§0 baseline).

**Search tier used:** ripgrep + git (floor).

## §1 Task, restated
Re-check the two open `unsure` coverage verdict rows in
`.coder/coverage/absent_verdicts.csv` for `GhanaLSS`, table `food_security`,
waves `1987-88` (GLSS1) and `1988-89` (GLSS2) (GH #1131). Both rows currently
record `C4-notrun` because the shipped 78-page questionnaire PDFs are
image-only CCITT Group-4 scans with zero `/Font` objects. Deliver an opt-in
read-only diagnostic audit (`lsms_library/_ghanalss_glss12_food_security_c4_audit.py`)
and tests (`tests/test_gh1131_ghanalss_glss12_food_security_c4.py`) that:
(a) prove byte/stream/pixel identity across all 78 pages of the GLSS1 and GLSS2
questionnaire PDFs, (b) verify all 78 scan pages, all 170 `.DCT` dictionaries
(`77` in `1987-88`, `93` in `1988-89`), and both joint Basic Information
Document PDFs (`GHA_1988_GLSS_Basicinfo_EN.pdf` and
`GHA_1987_GLSS_Basicinfo_EN.pdf`), and (c) evaluate whether `1987-88` qualifies
for `not-asked` while framing both C4 options for `1988-89` without mutating
`.coder/coverage/absent_verdicts.csv` or `lsms_library/countries/GhanaLSS/`
until a human C4 decision is taken on `1988-89`.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `local_tools._ensure_dvc_pulled` | `lsms_library/local_tools.py:679` | Sanctioned lock-free L1 DVC cache warm hook | yes | reuse |
| `paths.countries_root` / `paths.data_root` | `lsms_library/paths.py` | Resolve countries tree & L1 `dvc-cache` directory | yes | reuse |
| `coverage.load_verdicts` / `default_verdicts_path` | `lsms_library/coverage.py` | Load & validate `.coder/coverage/absent_verdicts.csv` | `tests/test_coverage_matrix.py:620` | reuse (read-only verification) |
| `_build_registry._BUILD_TRANSFORMS` / `_closure_parts` | `lsms_library/_build_registry.py` | Build-transform fingerprint closure inspection | `tests/test_null_read_guard.py:419` | reuse (zero-coupling guard) |
| `render_pages.py` & `PAGE_INDEX.org` | `slurm_logs/ghana_audit/glss2_questionnaire/` | Prior GH #695 CCITT->TIFF->PIL render script (depended on `pdfminer`) and 78-page index | no (ad-hoc log) | reference; pure-Python stdlib parser needed because `pdfminer` and `pypdf` are absent from `.venv` |
| `_ghanalss_glss12_food_security_c4_audit.py` | `lsms_library/_ghanalss_glss12_food_security_c4_audit.py` | Opt-in read-only GH #1131 forensic PDF/DCT/BID C4 audit | `tests/test_gh1131_ghanalss_glss12_food_security_c4.py` | new |

## §3 Definitions & conventions in force
- **Coverage verdict vocabulary (`not-asked`, `unsure`, `correctly-empty`, etc.)**:
  `.coder/coverage/absent_verdicts.csv` and `tests/test_coverage_matrix.py:555-680`.
  `unsure` keeps a cell open in the queue; `not-asked` closes an `absent` cell
  only when evidence is complete.
- **`GhanaLSS` `food_security` scope**: wired only for `2016-17` (`g7sec9c.dta`,
  FAO FIES 8-item battery; `GhanaLSS/_/CONTENTS.org` §"A `sec9c` filename is not
  a food-security module", lines 4900-4910). `S9C.DTA`/`SEC9C.DTA` in GLSS3-6
  are market availability of consumer items, not household food security.
- **GLSS1/GLSS2 scan & joint-BID facts**: `GhanaLSS/_/CONTENTS.org` §"Two facts
  found doing it" (lines 2688-2714) and §"Questionnaire PDFs" (lines 4850-4883).
  GH #781 already accepted the joint-BID + D1 chain to close
  `GhanaLSS,food_prices,1988-89` as `correctly-empty`
  (`.coder/coverage/absent_verdicts.csv:36`).
- **Sanctioned IO & zero cache-hash movement**: `STANDING.md §4`; unimported
  diagnostic audit modules follow the pattern of
  `lsms_library/_erhs_1995_sugar_unit_audit.py` and
  `lsms_library/_tanzania_muac_audit.py`.

## §4 Invariants & assumptions
- `pypdf`, `pdfminer`, `poppler`, and `tesseract` are **not** installed in the
  project `.venv`; Pillow (`PIL`) and stdlib (`re`, `zlib`, `struct`, `hashlib`)
  are installed. Any programmatic audit must therefore use pure Python + Pillow.
- Both `GHA_1987_GLSS_Questionnaire_EN.pdf` and
  `GHA_1988_GLSS_Household_Questionnaire_EN.pdf` are `%PDF-1.6` files with 5
  Flate-compressed `/Type /ObjStm` object streams; a parser that ignores
  `/ObjStm` misses page and metadata objects.
- Three short sub-modules distributed in `.DAT`/`.DCT` files (`14B` Miscellaneous
  Income, `16B` Anthropometrics Round Two, and `17B` Cognitive Skills Tests
  Round Two in `1988-89`) are omitted from the 78-page scanned booklet; C4
  analysis must record this gap explicitly and close it via BID §2.1 + `.DCT`
  schemas rather than asserting 100% of printed pages were scanned.
- Conversely, pages 4-5 (`0B`/`0C`) and pages 77-78 (pen-annotated `GLSY2.Y17A`
  and `GLSY2.17C`) are present inside the shared 78-page scan even though the
  BID notes `0B`/`0C` and `17A-C` data exist only for `1988-89`.
- Zero edits to `lsms_library/countries/GhanaLSS/` or `.coder/coverage/` in this
  worker branch: `0` cache hashes moved, and `.coder/coverage/absent_verdicts.csv`
  remains untouched pending human C4 judgment on `1988-89`.
- All text IO passes `encoding="utf-8"`; zero hardcoded 64-char hex digests;
  zero `pytest.skip` / `pytest.importorskip`; zero microdata household IDs.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| L1 DVC blob warming & path resolution | reuse (`local_tools._ensure_dvc_pulled`, `countries_root`, `data_root`) | §0 standing baseline (`STANDING.md §4`) |
| Coverage CSV validation | reuse (`coverage.load_verdicts`) | §2 existing tested loader |
| Build-fingerprint zero-coupling check | reuse (`_build_registry._BUILD_TRANSFORMS`, `_closure_parts`) | §2 existing structural guard |
| Pure-Python PDF 1.6 ObjStm + CCITT->TIFF + text-stream audit | new (`_ghanalss_glss12_food_security_c4_audit.py`) | `slurm_logs/.../render_pages.py` requires `pdfminer` (not in `.venv`) and performs no stream-identity, BID text, or `.DCT` audit |

## §6 Open questions for the human
- **GH #1131 `1988-89` C4 evidentiary bar (Option A vs Option B)**:
  `1987-88` qualifies for `not-asked` (`C1-names-only;C2;C4`). For `1988-89`,
  does the maintainer accept **Option A (`not-asked`)** via the joint-BID
  `"repeated"` + composite scan (`0B`/`0C`/`GLSY2.Y17A`/`GLSY2.17C`) + 71
  shared `Y*` `.DCT` zero-added-variable chain (matching GH #781's precedent
  for `food_prices 1988-89`), or prefer **Option B (keep `unsure`)** pending an
  un-republished independent GLSS2 blank form? This decision gates updating
  rows 2-3 of `.coder/coverage/absent_verdicts.csv`.

---
### Phase 3 — verification
- `resolve_dvc_tracked_blob` — OK (anchored on §2, §4): wraps `local_tools._ensure_dvc_pulled`, `countries_root()`, and `data_root()`.
- `parse_pdf_objects` / `ccitt_to_tiff` / `extract_ccitt_page_digests` / `compare_questionnaire_pdfs` — OK (anchored on §4, §5): stdlib + Pillow only; handles `%PDF-1.6` `/ObjStm`; proves 78/78 CCITT stream & decoded pixel identity and 426/435 object identity.
- `extract_pdf_text_pages` / `audit_basicinfo_pdf` — OK (anchored on §3, §5): stdlib FlateDecode text-stream audit of both joint BIDs (`56` pp and `60` pp).
- `parse_dct_text` / `audit_dct_corpus` — OK (anchored on §4, §5): UTF-8 sweep of all 77 (`1987-88`) and 93 (`1988-89`) `.DCT` files.
- `evaluate_food_security_c4_verdicts` / `run_full_c4_audit` — OK (anchored on §1, §3, §6): strictly read-only, leaves `.coder/coverage/absent_verdicts.csv` untouched, zero build-fingerprint coupling.
