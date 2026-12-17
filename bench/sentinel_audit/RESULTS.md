# Native survey inputs examined on 16 December 2026

This is a snapshot of the locally available survey releases for
[#1983](https://github.com/ligon/LSMS_Library/issues/1983).
The main question is whether a code that means “unknown” in one field
can become a measured value, a price or a classification. **The same
number can be a valid answer elsewhere.** The inventory preserves the
source and separates the evidence from any decoding rule.

The [Tanzania additions](#tanzania-nps-additions-after-the-snapshot) are
reported separately so the original counts remain reproducible.

## Coverage

The run enumerated **11,673 tracked sidecars**. Of the inputs with records
that the readers could examine, 9,405 were directly tracked and 497 were
additional members of ZIPs or DVC directories. The combined 9,902 inputs
represented 9,778 distinct payload and dictionary combinations. The
following totals count columns at each examined path, including repeated
names, unmapped columns and physical keys. They count null cells too.

| Scope | Inputs | Columns |
|---|---:|---:|
| Direct | 9,405 | 350,421 |
| Additional members | 497 | 11,203 |
| Combined | 9,902 | **361,624** |

These columns contain **7,687,632,254 cells**. There were 10,891 columns
with only reader nulls and another 1,982 with at least one blank and
otherwise only blanks or nulls. For 1,250 columns a referenced value
dictionary was unavailable. A dictionary gap can overlap other counts.

The registered scope covers 38 countries, 148 logical rounds and 131
physical folders. Eleven other collections enter through their sidecars.
A shared folder may serve several visits. Four registered folders had no
directly examined table, covering Armenia 1996 and Nepal 1995–96,
2003–04 and 2010–11. A file in a folder does not establish that a specific
wave loader uses it.

Seven inputs contained only a schema (#2050). A further 67 reader gaps
included 33 missing dictionaries for record layouts, 24 unsupported
formats, six ambiguous delimiters, two reader errors, a workbook with
uncached formulas and one input with no columns. Four of the 67 were
under documentation. These counts do not include formats outside the
inventory's reader list. Questions about historical files remain in
#2041–#2045 and #2048–#2053.

## What the signals mean

- 6,785 columns had at least one candidate containing four successive
  nines after removing the decimal point. Of these, 1,041 had **only**
  candidates that coincide with signed powers of ten at source precision.
  Another 97 had both kinds. For example, a single-precision 10,000
  cannot distinguish 10,000 from 9999.9999 (#2071, #2072).
- 374 columns had at least one such candidate with a label suggesting
  nonresponse. Links use the exact stored number. Rounding a separate
  dictionary key to single precision could attach a label to the wrong
  answer (#2082). Two label checks recovered unknown-answer hints
  for 15,062 birth months in Guinea-Bissau (#2056) and 29 answers
  across two Cambodian fields (#2069). Both checks keep the reported codes.
- The scanner also records shorter codes, negative values, text and
  format-defined missing values. These signals overlap. The exclusive
  `evidence` classification in the raw summary gives priority to some
  of them. A column with a Stata tag and 9999 contributes to the count
  above even if its primary evidence is the tag.

A narrower check of the survey configurations located 5,595 of 5,694
YAML references at a single position each, covering 4,574 distinct fields.
The other references had no exact path (45), no exact variable (27) or
only a file declaration (27). We reviewed the 107 declarations with long
nines, comprising 98 output and nine index references to 104 distinct
positions. This includes the separate Togo `Data1/` layout. Ambiguous
entries remain open, including several amounts in #2059–#2067.
Declarations alone do not reveal what an arbitrary script reads.

## Selected checks against the API

| Evidence | Effect on the output |
|---|---|
| Mali 2014–15 food quantities, #1983 and #2020 | Masking 1,183 confirmed missing quantities before combining visits preserves 90,885 payments worth XOF 152,532,260. The optional median-valued total falls from XOF 1,157,784,679 to XOF 253,255,290. |
| Burkina Faso 2021–22 panel, #2054 | Withholding the affected amount on two weekly food purchases lowers the sum by XOF 4,799.52. Both quantities remain. |
| Burkina Faso 2021–22 assets, #2058 | Twenty-six durations of 9,999 years become unknown. The purchase and resale amounts remain. |
| Niger 2014–15 roster, #2073 | Seven respondents in the 95-and-over category retain its lower bound of 95. The exact ages are unknown. Three missing ages stay missing. |
| Mali and Niger 2014–15 work, #2076 | 73 people in Mali and three in Niger move from a positive working-age flag to unknown. All 38 positive hours reports in these groups remain. See #2079 for older direct Wave caches. |
| Food insecurity, #2074 and #2077 | Direct Wave reads of the eight binary items retain nullable answers in 13 rounds. The Country and Feature checks included 123,335 rows with a 4,000-row control. The interpretation of partial scores remains open in #2075. |

Two independent Stata readers agreed on the classification of
187,429,142 entries in 7,030 tagged integer fields across 546 files.
They found 112,953,671 ordinary missing values, 4,517,670 special
tags and 69,957,801 ordinary integers. A previous scanner understated
ordinary missingness by 9,269,014 in 639 fields of 109 files (#2080).
Replaying the corrected scanner on the same inputs gave the same
file and field reports. A new scan should still find the native codes
even after the public API handles them correctly.

## Reproduce the column counts

Use the [container scan](README.md#additional-inputs-in-zips-and-dvc-directories)
from this revision with an authorized local cache. Pass the output directory
to the following script. Keep the detailed inventory private. The code
prints only counts by collection and in total. A different local inventory
can give different results.

```python
from collections import Counter, defaultdict
import json
from pathlib import Path
import sys

root = Path(sys.argv[1])
totals = defaultdict(Counter)


def records(file):
    with (root / file).open(encoding="utf-8") as stream:
        for line in stream:
            yield json.loads(line)


for files, fields in [("files.jsonl", "fields.jsonl"),
                      ("members.jsonl", "member_fields.jsonl")]:
    accepted = {r["file"]: r for r in records(files) if r["status"] == "examined"}
    for r in accepted.values():
        totals[r["country"]]["inputs"] += 1
    seen = Counter()
    for f in records(fields):
        if f["file"] not in accepted:
            continue
        seen[f["file"]] += 1
        c = totals[accepted[f["file"]]["country"]]
        c["columns"] += 1
        c["cells"] += f["rows"]
        c["null_only"] += f["rows"] > 0 and f["nulls"] == f["rows"]
        c["no_dictionary"] += bool(f.get("label_set_unavailable"))
        hits = {s for s in f["signals"]
                if s.startswith("code:") and "9999" in s.replace(".", "")}
        if hits:
            aliases = set(f.get("round_number_aliases", {}))
            labelled = {"code:" + k for k in f["labelled_codes"]}
            c["nines"] += 1
            c["alias_only"] += hits <= aliases
            c["mixed"] += bool(hits & aliases and hits - aliases)
            c["linked"] += bool(hits & labelled)
    assert all(seen[k] == r["fields"] for k, r in accepted.items())
print(json.dumps(totals, sort_keys=True))
print(json.dumps(sum(totals.values(), Counter()), sort_keys=True))
```

## Examined inputs by collection

Counts are per column. The last column is a subset of the preceding one.
A zero in the inputs column means the scan had no examined table for
that collection. The source review remains open.

| Collection | Inputs | Columns | Cells | Repeated nines | With a label hint |
|---|---:|---:|---:|---:|---:|
| Afghanistan | 26 | 2,862 | 73,122,460 | 82 | 0 |
| Albania | 215 | 14,322 | 98,144,859 | 13 | 0 |
| Armenia | 346 | 12,046 | 416,215,562 | 7 | 0 |
| Azerbaijan | 31 | 374 | 1,797,899 | 0 | 0 |
| Benin | 112 | 3,911 | 161,732,459 | 178 | 1 |
| Bosnia-Herzegovina | 71 | 4,205 | 53,040,326 | 164 | 0 |
| Brazil | 57 | 1,055 | 16,542,630 | 9 | 0 |
| Bulgaria | 285 | 7,234 | 53,478,225 | 36 | 19 |
| Burkina_Faso | 204 | 7,847 | 336,020,697 | 260 | 11 |
| Cambodia | 33 | 686 | 12,646,259 | 13 | 13 |
| China | 119 | 2,730 | 1,386,563 | 18 | 0 |
| CotedIvoire | 439 | 10,058 | 285,723,449 | 75 | 0 |
| Ethiopia | 341 | 13,602 | 290,011,002 | 12 | 0 |
| EthiopiaRHS | 257 | 11,375 | 27,982,865 | 140 | 0 |
| GhanaAHIES | 6 | 2,960 | 516,983,986 | 19 | 0 |
| GhanaLSS | 970 | 19,193 | 956,519,284 | 421 | 22 |
| GhanaSPS | 323 | 13,406 | 172,170,991 | 55 | 0 |
| Guatemala | 53 | 2,456 | 65,863,485 | 165 | 6 |
| Guinea-Bissau | 112 | 4,094 | 125,544,736 | 106 | 5 |
| Guyana | 22 | 874 | 4,429,664 | 2 | 0 |
| Harmonized_LSMS-HBI | 3 | 91 | 8,745,095 | 0 | 0 |
| Harmonized_LSMS-ISA_Ag | 1 | 224 | 63,123,872 | 7 | 0 |
| India | 52 | 1,392 | 3,270,661 | 1 | 0 |
| Iraq | 49 | 2,192 | 243,287,085 | 3 | 0 |
| Kazakhstan | 23 | 3,741 | 9,766,567 | 2 | 0 |
| KenyaLPS | 22 | 25,175 | 112,063,178 | 811 | 28 |
| Kosovo | 87 | 1,931 | 11,179,993 | 3 | 0 |
| Kyrgyz Republic | 134 | 16,096 | 61,494,789 | 293 | 0 |
| Liberia | 118 | 3,595 | 110,362,969 | 16 | 7 |
| Malawi | 869 | 32,026 | 840,033,385 | 327 | 10 |
| Mali | 205 | 7,293 | 225,091,399 | 471 | 53 |
| Nepal | 0 | 0 | 0 | 0 | 0 |
| Nicaragua | 104 | 8,077 | 77,764,044 | 234 | 93 |
| Niger | 291 | 9,874 | 287,702,280 | 570 | 57 |
| Nigeria | 962 | 28,947 | 894,019,182 | 129 | 20 |
| Pakistan | 219 | 3,878 | 21,076,864 | 14 | 0 |
| Panama | 95 | 6,932 | 138,755,885 | 531 | 1 |
| Peru | 246 | 4,876 | 22,924,696 | 200 | 0 |
| Rwanda | 58 | 1,390 | 94,339,906 | 1 | 0 |
| Senegal | 110 | 4,141 | 159,208,148 | 258 | 2 |
| Serbia | 16 | 2,112 | 32,562,200 | 48 | 2 |
| Serbia and Montenegro | 44 | 8,977 | 30,543,991 | 178 | 0 |
| South Africa | 71 | 832 | 11,813,890 | 0 | 0 |
| Tajikistan | 171 | 7,137 | 45,478,909 | 218 | 10 |
| Tanzania | 275 | 8,031 | 184,598,485 | 64 | 10 |
| Tanzania_Kegera | 513 | 15,434 | 47,457,961 | 298 | 0 |
| Timor-Leste | 117 | 1,803 | 15,401,647 | 12 | 0 |
| Togo | 111 | 4,697 | 87,223,962 | 44 | 1 |
| Uganda | 914 | 15,440 | 178,983,810 | 277 | 3 |

## Tanzania NPS additions after the snapshot

The [original Tanzania agriculture acquisition](../../examples/tanzania_nps/README.md)
added 104 Stata files after the snapshot above. We reran the scan for
Tanzania on both revisions. All 275 previously examined Tanzania files produced identical field reports. These counts include every physical column and every cell position, including reader nulls.

| Added sources | Files | Columns | Cells | Columns with a signal | With an observed label hint | With repeated nines |
|---|---:|---:|---:|---:|---:|---:|
| 2008–09, study 76 | 29 | 964 | 8,453,098 | 297 | 90 | 6 |
| 2010–11, study 1050 | 27 | 802 | 6,969,589 | 114 | 11 | 2 |
| 2012–13, study 2252 | 26 | 929 | 8,986,763 | 171 | 8 | 6 |
| 2014–15 Refresh, study 2862 | 22 | 859 | 5,437,389 | 163 | 7 | 6 |
| **Added** | **104** | **3,554** | **29,846,839** | **745** | **116** | **20** |

The four rounds share a folder. Each path counts once. The 42 Uniform Panel Dataset files, eight earlier geovariable files and separate Extended sample (3455) contribute no additions. Across Tanzania’s three registered folders serving six rounds, examined inputs rose from 191 to 295 and columns from 5,827 to 9,381. Including the two other Tanzania folders gives **379 inputs, 11,585 columns and 214,445,324 cells**. The local comparison without `xlrd` could not read one earlier questionnaire workbook. With `xlrd` 2.0.2, the full inventory classified that workbook as documentation. Neither treatment adds it to the examined survey inputs. No new path appears in the direct YAML references checked for #1983.

Among the additions, 85 columns contained only nulls and 37 contained only blanks or blanks and nulls. Three R1 staff-code fields referenced unavailable dictionaries. An observed label hint means an answer matches a value label suggesting nonresponse. **None of the 20 columns with repeated nines has such a link for those codes.** In two, single precision makes the candidate indistinguishable from a power of ten (#2072). The other 18 contain 10,589 literal `9999` cells.

Of these, 10,579 are impossible years in sections 6A and 6B of [R3](https://microdata.worldbank.org/catalog/2252/download/34039#page=27) and [R4 Refresh](https://microdata.worldbank.org/catalog/2862/download/46536#page=27). Check year and month separately before deriving dates. Six invalid years have a usable month. The remaining ten literals occur in livestock counts, a trade classification and harvest or sale quantities. Their interpretation requires separate evidence. The scan preserves all responses. See [#2119](https://github.com/ligon/LSMS_Library/issues/2119).

For a local comparison, run the scan with `--countries Tanzania --containers` in separate private directories before and after the acquisition. Group added paths by `NPS-R1` through `NPS-R4` and use the column definitions above.
