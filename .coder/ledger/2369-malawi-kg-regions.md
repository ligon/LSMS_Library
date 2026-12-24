# GH #2369: Central and Southern exchanged in Malawi's IHS3 kilogram factors

- **Reuse.** `scan_script_data_refs` + `source_fingerprint` (`Wave._input_hash`) already version a literal
  `../../2010-11/_/ihs3_conversions.csv`; no new hashing was written. Pinned by a test.
- **Source.** Appendix D of the PDF, read on its own (pypdf): 277 item-units, 0 unmatched on either side.
  North equal in 277; Central/Southern equal only when exchanged in 205, the same in 72. The issue counted
  271 and 199; the 6 it left out are of the same kind.
- **Headings.** IHS5's factor file reuses IHS3 pairs: 32 as printed, 1 exchanged. Prices: no signal.
- **Rebuild cost.** 27 of 579 country keys (all Malawi), 29 of 2,436 wave keys (27 for 2010-11, plus
  `food_acquired` in 2013-14 and 2016-17), 0 build or import fingerprints.
- **Left.** `Malawi/_/Makefile` names the CSV for none of the three waves (`make -n -W` on it: "up to date",
  2010-11 included; ledger 1237 section 6 recorded two). Only a direct `make` is affected: the library forces the
  build. Naming it would edit an executable line, so three `make:` proofs in `data_scheme.yml` need renewing.
