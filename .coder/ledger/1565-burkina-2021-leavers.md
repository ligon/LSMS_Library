# Prior-Art Ledger — GH #1565 Burkina Faso 2021-22 leavers as flagged roster rows

> Per-task ledger. Inherits `STANDING.md`; cites it, `CLAUDE.md`,
> `lsms_library/data_info.yml` and the two countries' `CONTENTS.org` rather than
> re-copying them. Base `3364ad4128bf18f53dff1d4d633460d6f8a856e8` (development).

**Search tier used:** ripgrep + git (floor). GitNexus was not used.

## §1 Task, restated

Ruling @ligon 2026-12-01 on GH #1565, Burkina Faso 2021-22 panel: the people the
panel `s01` lists as no longer members (`s01q00aa` = Non) are served in
`household_roster` as flagged rows "in the Guinea-Bissau form" instead of being
deleted by the framework's all-null finalizer. On those rows `Departed` is True,
`MonthsSpent` is NA (so the runtime-derived `household_characteristics` and
household size do not change), and the coded departure reason `s01q00b` is served
in an optional roster column filled only on departed rows. `Departed` becomes a
canonical optional `household_roster` column in `data_info.yml`. Mali and Niger
(no coded reason in their releases) and 2018-19 are untouched. The ruling is
explicit for Burkina; the Guinea-Bissau ruling (2026-11-13) is the FORM, not
the authority.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| GB `household_roster` hook | `Guinea-Bissau/2021-22/_/mapping.py:63-108` | `StillMember` -> `Departed` (`~still.map(_STILL).fillna(True)`, so unasked rows are members); withholds a leaver's `MonthsSpent`; drops the helper column | `tests/test_gnb_2021_wave.py:157-172, 295-358` (data-gated) | **reuse the form** (same rule, Burkina's own `Oui`/`Non` answers); no cross-country import of a wave module |
| GB `withhold_departed_months` + key `departed-monthsspent-withheld` | same file `:116-142`; `Guinea-Bissau/_/derivations.yml` | masks 12 recorded `s01q12` answers of leavers and keys them | `test_the_departed_months_key_is_registered` | **not reused**: Burkina's leavers carry no `s01q12` answer (measured, §4), so nothing is withheld and no key is needed; the Burkina hook refuses instead if one ever appears |
| GB `Departed` declaration | `Guinea-Bissau/_/data_scheme.yml:27-33` | country-level optional bool, "a proposal" | via the GB tests | superseded by the canonical entry; **left in place** (an edit there is a whole-country Guinea-Bissau cache event for a comment; the canonical entry wins anyway, `country.py` `_enforce_canonical_dtypes`) |
| Burkina 2021-22 roster YAML | `Burkina_Faso/2021-22/_/data_info.yml:70-122` | panel + cross-section `s01`, `MonthsSpent` from `s01q12` Oui/Non -> 12/0 | Burkina roster/sample tests | **extend**: two more myvars (`s01q00aa`, `s01q00b`) |
| Burkina 2021-22 `household_roster` hook | `Burkina_Faso/2021-22/_/mapping.py:242-263` | age from DOB components | indirectly | **extend**: flag, reason, guard |
| all-null finalizer | `lsms_library/country.py:4548-4579` | `dropna(how='all')` after dtype enforcement; today deletes the 4,161 blank leaver rows | GH #645 logging | reuse, untouched: a non-null `Departed` on every 2021-22 row is what lets the leavers through |
| canonical dtype pass | `lsms_library/country.py:9371-9410` (`_coerce_to_boolean` at `:8852`) | casts a canonical `bool` column to `boolean` | schema tests | reuse: `Departed` declared `type: bool` |
| residence filter | `lsms_library/transformations.py:795-840` | `household_characteristics` keeps a member only if `MonthsSpent` (coalesced) is non-NA and > 0, or age < 1 | `tests/test_roster_residence_filter.py`, `tests/test_roster_to_characteristics_movers.py` | reuse: a leaver with NA `MonthsSpent` and NA age is not counted |
| `_expand_kinship` | `lsms_library/country.py:8889` | Relationship -> G/D/A | kinship tests | reuse; leaver `Relationship` is NA |

## §3 Definitions & conventions in force

- `household_roster` canonical columns and `Derivation` note: `lsms_library/data_info.yml:441-502`.
- `MonthsSpent` semantics and the EHCVM Oui/Non -> 12/0 rule: `CLAUDE.md` §"MonthsSpent / MonthsAway / WeeksAway".
- Derived values: a withheld answer is a construction that carries a key (`CLAUDE.md` §"Derived Values"; GB precedent). An identity on a source label (the reason as decoded) is not.
- The GB form, in words: `Guinea-Bissau/_/CONTENTS.org:1046-1067`.
- The Burkina finding that a reason column changes which rows survive: `Burkina_Faso/_/CONTENTS.org:3578-3583`; the native projection (4,161 leavers = 4,161 coded reasons = 4,161 wholly blank payloads, 1,733 households; panel 26,523 + CS 47,090 - 4,161 = 69,452): GH #1565 body, "Burkina Faso exact scope — November 25, 2026".

## §4 Invariants & assumptions

- Active rows: the 69,452 served today are exactly the rows that keep at least one non-null payload column; adding a column that is non-null on EVERY 2021-22 row (`Departed`) must not resurrect any other blank row. Holds iff the only wholly blank rows are the 4,161 leavers. Re-measured 2026-12-02 on the held panel `s01` (md5 `9621ddae0aef1aec40a59e66ef3344fe`): 26,523 rows, `s01q00aa` OUI 17,281 / NON 4,161 / blank 5,081; `s01q00b` on exactly the 4,161 NON rows (1,733 households); every roster payload field blank on them, `s01q12` included; 0 member rows wholly blank; no duplicate (grappe, menage, pid). The cross-section `s01` has `s01q00aa` (blank on all 47,090) and no `s01q00b`; a multi-file read fills the missing column NA (`country.py` `missing_ok=multiple_files`).
- `Departed` is False on a row the question was not put to (new panel members, the whole cross-section), as in GB. Labels are upper case (`OUI`/`NON`); the rule lower-cases.
- `DepartureReason` is the file's own value label of `s01q00b`, filled only where `Departed`; a reason on a member row is refused (`ValueError`), not masked.
- A leaver's `MonthsSpent` is NA because `s01q12` is blank on all of them; a leaver with an answer is refused (it would need a registered withheld key, as GB's).
- 2018-19 does not ask: its rows carry `Departed` NA and no reason (column NA after concat).
- Cache: `2021-22/_/data_info.yml` and `2021-22/_/mapping.py` are 2021-22 wave inputs; `_/data_scheme.yml` is a whole-country input. Canonical `lsms_library/data_info.yml` is read-path (in no fingerprint). Expected: every Burkina country-table hash and the 2021-22 wave hashes; no other country.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| `Departed` rule | reuse the GB rule, re-spelled for `Oui`/`Non` | the ruling names the GB form |
| `Departed` declaration | **new** canonical optional bool in `data_info.yml` | the ruling promotes it; country-level GB entry left as is |
| `MonthsSpent` on leavers | reuse the residence filter; guard, no key | nothing to withhold (all blank) |
| reason column | **new** country-level optional `DepartureReason: str` in Burkina `data_scheme.yml` | the ruling says "an optional roster column"; no precedent name exists in the corpus; pairs with `Departed` |
| reason labels | identity on the file's value labels | no harmonisation was ruled; a label table would be a new vocabulary decision |

## §6 Open questions for the human

- Name of the reason column (`DepartureReason`) is the agent's choice; no canonical name was ruled.
- Guinea-Bissau's `data_scheme.yml` comment still calls `Departed` "a proposal"; editing it is a GB whole-country cache event, so it is left for the next GB edit.

---
### Phase 3 — verification (fill at task end)

- `departed_members` (`Burkina_Faso/2021-22/_/mapping.py`) — OK (anchored on §2 GB hook, §4): GB's `~still.map(...).fillna(True)` rule; positional; refuses an unknown answer, a reason on a member and a leaver's `s01q12` answer rather than withholding without a key (§3 Derived Values).
- `household_roster` hook — OK (§2): adds the two columns, drops `StillMember`, age logic unchanged.
- 2021-22 `data_info.yml` myvars — OK (§4): two reads; cross-section fills NA.
- canonical `Departed` — OK (§5): `type: bool, optional: true`; read-path only.
- Burkina `DepartureReason` declaration — OK (§5): country optional `str`.
- `roster_to_characteristics` — reused, not changed (§2): leavers have NA `MonthsSpent` and NA age.
- Measured cold in a private root, base `3364ad412` vs candidate: `household_roster` 2021-22 73,613 = 69,452 + 4,161; the `Departed` False rows `assert_frame_equal` to base on base's columns (index, values, dtypes); 2018-19 `assert_frame_equal` to base, new columns all NA; `household_characteristics` `assert_frame_equal` to base (17,394 rows); `Feature('household_roster')(countries=['Burkina_Faso'])` assembles, 197,768 rows. Hash census: 50 of 2,879 move, all Burkina (25 country, 25 2021-22 wave).

