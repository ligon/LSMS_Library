# Prior-Art Ledger — GH #2343: an organic total of 98 under corralling

**Search tier used:** ripgrep + git floor (GitNexus not available on this node; call sites
swept with `rg`, see §2).

## §1 Task, restated

Maintainer ruling 2026-12-23 on GH #2343, three items:

1. In 2021-22, a household organic-fertilizer total `s16bq03a` (EHCVM-2 `s16b`, input codes
   1 animal waste and 2 household refuse) of exactly 98 is unknown where at least one of the
   same household's parcel amounts `s16aq24a` (`s16a`, 16A.24) is 98.  The row stays; only the
   amount is blank.  Expected: Niger 23, Senegal 28, Togo 7, Benin 2, Mali 3 = 63.
2. Togo 2021-22 grappe 310 menage 2, 99 kg: unknown too, as a named exception for that one
   line.  No other 99.
3. Everything else is served as recorded, and recorded in each `CONTENTS.org` as looked at
   and kept.

Table: `plot_inputs` (household x input lines; Niger and Mali also carry parcel rows).  The
served `Quantity` of the named lines becomes NA; `u` and every other column stay.

## §2 Existing machinery (this task's area)

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| `missing_codes.decode` + tier-B `missing_codes.yml` (`when: {variable, equals}`) | `lsms_library/missing_codes.py` | decodes a code to NA at the read, per file, with evidence | not used: a `when:` sees one file only, and the rule needs `s16a` |
| `niger._parcel_input_quantity` (Q24a 98 mask) | `countries/Niger/_/niger.py` | masks the PARCEL 98 silently | left as is; no per-row signal |
| `ehcvm_2021_parcel_inputs` (Q24a 98 mask) | `countries/Mali/2021-22/_/plot_inputs.py` | same, Mali | left as is |
| Derivation registry, `derivations.yml`, `Country.derivation_inputs` | `lsms_library/derivations.py` | a served construction keyed per row, with its inputs recoverable | **reused** |
| `Mali::plot_inputs::tonne-code-withheld` | `countries/Mali/_/derivations.yml` | precedent: a quantity withheld (NA), row kept, key on the row, released value in `derivation_inputs` | pattern followed |
| `ehcvm.derive_ehcvm_purchase_value` | `lsms_library/ehcvm.py` | precedent: one shared function registered once per country | pattern followed |
| `ehcvm.served_unit_labels` | `lsms_library/ehcvm.py` | already imported by the five scripts | unchanged |

Call sites of everything new: the five `2021-22/_/plot_inputs.py`, the five
`2021-22/_/mapping.py` `inputs_unknown_manure_total`, `mali.applied_s16b_lines` (Mali script
and Mali mapping only).  No existing symbol's signature changed.

## §3 Definitions & conventions in force

- 16A.24 instruction "[Inscrire 98 pour les cas de parcage diect ou indirect où le répondant
  ne peut déterminer la quantité]": NER p.72, SEN p.74, TGO p.75, BEN p.76, MLI p.76 (both
  passages).  16B.03 "Pouvez-vous rappeler la quantité totale de [INTRANT] utilisée durant la
  campagne 2021/2022 ?" prints no code: NER p.80, SEN pp.83-84, TGO p.84, BEN p.85, MLI p.85.
- `s16aq24a` value label 98 = 'Parcage directe/Ne sait pas' in the released files.
- `s16bq01` codes 1 and 2 are "Engrais organiques - déchets d'animaux" and "Engrais organiques -
  Ordures ménagères" in all five 2021-22 files (read from the files, `TestReleased`).
- A derived value is first-class and carries its key (CLAUDE.md, "Derived Values").

## §4 Invariants & assumptions

- The key goes on the row AFTER the wave's own construction and before `to_parquet`; no
  collapse runs between (household x input is unique in all five).
- Mali: the projected household frame is in the order of the applied raw lines;
  `mali.applied_s16b_lines` checks input code and total row for row and refuses otherwise.
- Niger: `_finish_with_acquisition` filters rows and re-attaches columns positionally; the
  key rides with the acquisition columns, and the script asserts every keyed line survives.
- Niger pins its wave scripts by sha256 (`Niger/_/data_scheme.yml`); the 2021-22 pin moved.
- Senegal: the projected frame keeps the raw transport (`s16bq03a` included, GH #1483); the
  rule reads it there, and does not touch it.

## §5 Reuse decision — how the blanked rows are recorded

| option | sees `s16a`? | per-row signal | released value recoverable | decision |
|---|---|---|---|---|
| tier-B `missing_codes.yml` on `s16bq03a` = 98 (with `when: s16bq01`) | no | file-level report | `missing_codes=False` read | **rejected**: cannot apply the plot condition; it would also blank Burkina 2018-19 489/81 (a real total: 20 + 32 + 46) if extended, and every kept seed/NPK 98 |
| a silent mask, as Niger's parcel 98 | yes | none | no | **rejected**: a user cannot see which rows were blanked |
| **a registered derivation** (`<C>::plot_inputs::organic-total-98-unknown`) | yes | `Derivation` on the row; `attrs['derivations']` | `derivation_inputs` returns `s16bq03a` as released, with the household's 16A.24 amounts and the reason | **chosen** |

One function, `lsms_library.ehcvm.derive_unknown_manure_total(s16b, s16a, *, exceptions=())`,
in all five; `NamedUnknownTotal(grappe, menage, input_code, recorded, reason)` passes the
Togo line by name, and the build refuses if the release stops recording that value for it.
`stamp_unknown_manure_total` blanks `Quantity` only and unions the key with any key already
on the row.

## §6 Open questions for the human

- Senegal's served frame carries the raw transport column `s16bq03a`, so a blanked row shows
  98 there beside `Quantity` NA.  Kept on purpose (lossless contract, GH #1483); say if the
  served frame should drop it instead.
- The parcel 98 masks in Niger and Mali stay silent (no key).  Out of this ruling's scope.

---
### Measurements

(filled in below, §10)
