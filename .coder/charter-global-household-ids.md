# Workshop Charter — Country-Preserving Transforms + Globally Unique Household IDs (`A + 2C`)

> **Status:** Approved by @ligon (2026-12-27).
> - **`D1`:** Approved (`<PREFIX>:<local_i>` with `:` delimiter; ISO3 for single-survey countries and hyphenated survey codes `ETH` / `ETH-RHS`, `GHA-LSS` / `GHA-SPS` / `GHA-AHIES`, `TZA` / `TZA-KGR` for multi-survey countries).
> - **`D2`:** **`D2-staged`** — ship **PR 1 (Part A: country-preserving transforms & charts)** and **PR 2 (Part 2C: `<PREFIX>:` registry, `qualify_ids=` / `LSMS_QUALIFY_IDS`, read-path compatibility, and pooled CFE)** now with default `False` while open `agw27/*` PRs merge; record `<PREFIX>:<origin>[_sN|_hN]` on GH #2430 for clean default cutover.
> - **`D3`:** Confirmed (`demands.prepare_demand_inputs(..., pool_countries=True)` opt-in, default `False`, requiring single shared `currency` / `numeraire=` and qualifying `m` as `<PREFIX>:<market>`).
> - **`D4`:** Confirmed (per-country partitioning by default when `country` is present on `food_kg_factors`, `food_acquired_valued`, `median_price_valuation`, and `asset_index`, while keeping opt-in cross-country pooling / future cross-country `Metrology` open; `lorenz_curve` refuses mixed-currency monetary frames).

## §0 Question, restated

Pooling countries via `Feature('table')()` produces frames whose local household identifiers `i` (and cluster identifiers `v` / market labels `m` / wave strings `t`) collide heavily across countries — **38,740** bare `i` strings (**83,981** household aliases, 19.1% of the 36-country warm corpus), **23,434** same-wave `(t, i)` tuples (**27,744** household-waves), **15,914** `(t, v, i)` tuples (**17,795** household-waves), and **1,632** `(t, v)` cluster pairs in `Burkina_Faso` × `CotedIvoire` `'2018-19'` alone.

1. **Part A (Country-preserving transforms & charts):** Complete the GH #1159 / #1160 / #1475 / #1616 contract across every remaining derivation, valuation, estimation, and visualization tool in `lsms_library` so that passing a `Feature(...)()` frame never silently drops `country`, merges colliding households/clusters across countries, or pools local-currency prices/PCA loadings across borders by default.
2. **Part 2C (Globally unique household IDs `i` across `Country` and `Feature`):** Provide a canonical bijective country/survey namespace prefix (`<PREFIX>:<local_i>`), composed cleanly with GH #2430's head-tracking lineage grammar (`<PREFIX>:<origin>[_sN|_hN]`), wired idempotently on the read path (`qualify_ids=` / `LSMS_QUALIFY_IDS`, default `False` under `D2-staged`) and into pooled CFE (`prepare_demand_inputs(..., pool_countries=True)`).

## §1 Scope & non-goals

**In scope:**
- **PR 1 (Part A):** Uniform `country`-preserving grouping and per-country default estimator partitioning (`pool_countries=False` by default, with `pool_countries=True` opt-ins kept open per `D4`) across all remaining functions in `lsms_library/transformations.py` and `lsms_library/visualizations.py`, plus `tests/test_pooled_country_collision_invariance.py`.
- **PR 2 (Part 2C, `D2-staged` + `D3`):** Bijective `Country Prefixes` registry in `lsms_library/data_info.yml`, public `country_prefix` / `country_from_prefix` / `qualify_ids` / `unqualify_ids` helpers, opt-in idempotent read-time qualification (`qualify_ids=` on `Country` & `Feature` + `LSMS_QUALIFY_IDS` env var), prefix compatibility in `_parcel_from_crop_plot`, `conversion.convert`, and `diagnostics.check_panel_consistency`, `demands.prepare_demand_inputs(..., pool_countries=True)`, and updating GH #2430 with the composite `<PREFIX>:<origin>[_sN|_hN]` grammar.

**Out of scope / non-goals:**
- Per-country head-tracking `household_lineage` curation (GH #2430 / #2425).
- Flipping `qualify_ids` default to `True` before the active `agw27/*` PR wave / #2430 cutover (`D2-staged`).
- Shared L2 cache writes, `dvc` CLI calls, or auto-merging PRs.

## §2 Definition of done — the loop oracle

- [ ] **C1 — Parametrized Slice-Invariance Suite (Part A):** `tests/test_pooled_country_collision_invariance.py` exercises every public table transform in `lsms_library.transformations` on a 2-country colliding-`(t, v, i, plot_id)` / divergent-currency `Feature` fixture and verifies leading `'country'` index, exact slice equality `transform(pooled).xs(c, level='country') == transform(frame_c)`, country-order invariance, and null-`country` `ValueError`.
- [ ] **C2 — Bijective Prefix Registry (Part 2C):** Every country declaring `_/data_scheme.yml` maps 1-to-1 to a distinct colon-free `<PREFIX>` in `data_info.yml`, pinned by unit test.
- [ ] **C3 — Read-Time Qualification & Idempotence (Part 2C):** Under `qualify_ids=True` / `LSMS_QUALIFY_IDS=1`: `Country(c)` and `Feature()` emit identical `<PREFIX>:<local_i>` (and default `False` leaves existing outputs unchanged); double-application is a strict no-op (covering `nutrition.py`); Uganda `yield_kg`, `ll.convert()`, and `check_panel_consistency()` pass with qualified `i`; 0 cross-country `i` collisions remain across warm/fixture countries.
- [ ] **C4 — Visualization & Pooled CFE Contracts:** `lorenz_curve` preserves `(country, i, t)` households and refuses multi-currency frames; `prepare_demand_inputs(..., pool_countries=True)` refuses mixed/missing currencies, qualifies `i` and `m` (`<PREFIX>:<m>`), preserves `pool_countries=False` refusal by default, and passes `cfe.Regression` validation.
- [ ] **C5 — Cache-Hash Isolation:** Measured against `074d8c43e6999adb02b842e5cfc34bef47232bc7`: `0 / 57` `build_transforms_fingerprint`s move, and `0` unexpected L2-country/L2-wave hashes move (Part A moves strictly the 3 documented `framework_imports_fingerprint` food-API `nutrition.py` countries `Ethiopia`, `GhanaLSS`, `Uganda`; Part 2C moves `0 / 603` country and `0 / 1,648` wave hashes).
- [ ] **C6 — Existing Suite & API Audit Green:** `scripts/api_surface_audit.py` exits 0; offline unit test suite passes under pinned BLAS/xdist settings.
- [ ] **C7 — Multi-Vendor Adversarial Red-Team & Final Review (incl. OpenAI `gpt-6.3-astra`):** Both Phase 4 (red-team against `C1`–`C6`) and Phase 6 (`code-reviewer` + `technical-editor`) include **OpenAI `gpt-6.3-astra`** (`codex exec -m gpt-6.3-astra -s read-only --ephemeral`) alongside an independent Gemini `research` reviewer, and all reviewers return `APPROVE`; docs/skills + `#2430` grammar note updated.

## §3 Constraints & assumptions

- **Review panel:** OpenAI `gpt-6.3-astra` + Gemini reviewers on every PR (`AGENTS.md` rule #5 enforced for any country-touching review).
- **Invariants:** Country-less single-country transforms never fabricate a `country` level from `attrs['country']`; opt-in `pool_countries=True` kept clean for future cross-country pooling / `Metrology` (`D4`); sanctioned IO only; no GitHub auto-closing keywords in commits.

## §4 Links

- **Prior-art ledgers:** `.coder/ledger/ws27-country-preserving-transforms.md` (PR 1) and `.coder/ledger/ws27-household-id-namespaces.md` (PR 2), inheriting `.coder/ledger/STANDING.md`.
- **Related:** `.coder/ledger/1159-pooled-reducers.md`, `.coder/ledger/1475-country-crop-transforms.md`, `.coder/ledger/1616-tlu-country-grouping.md`, GH #1439, GH #2430, GH #2425.

## §5 Resolved Phase 0–1 Rulings (@ligon, 2026-12-27)

- **D1:** Approved (`<PREFIX>:<local_i>` with `:` and hyphenated multi-survey prefixes).
- **D2:** `D2-staged` approved.
- **D3:** Confirmed (`prepare_demand_inputs(..., pool_countries=True)`).
- **D4:** Confirmed (default per-country partitioning when `country` is present, keeping cross-country `Metrology` / opt-in pooling open).
