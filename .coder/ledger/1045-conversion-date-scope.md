# Prior-art ledger — automatic conversion date scope (#1045)

Search tier: Git, ripgrep, actual protected source-free Country/convert
reproduction. See [STANDING.md](STANDING.md),
[1045-date-parser.md](1045-date-parser.md) and
[1045-niger-interview-date.md](1045-niger-interview-date.md).

## §1 Task, restated

An automatic household interview-date lookup for currency conversion should
request the logical waves present in the monetary frame for each country.
A stock subset historically consulted the whole country's Date table, so an
unrequested old/missing Date can force nominal dates or a strict-date failure.

## §2 Existing machinery

- `conversion._interview_dates`, `convert`, and
  `tests/test_conversion_interview_dates.py`: the (country, t, i) join, valid
  lowest visit, as-of factor and ordinary fallback already exist.
- `Country._read_l2_country_cache`, `datetime_parse.replay_datetime_audit`:
  stock same-open Country admission and audit replay already restrict to the
  requested logical visits. Reuse the Country method and canonical ID/finalize
  paths, not a raw Wave reader.
- `Country._aggregate_wave_data` and `Country._union_waves`, #891: a missing or
  stale shared path deliberately grows default Country coverage; a long
  wider rebuild is not appropriate for an incidental selected Date lookup.
- `Country.__getattr__` and `Feature.__call__`: monetary `numeraire` passes
  through the same convert owner; these call sites and defaults are unchanged.

## §3 Definitions and conventions in force

Niger EHCVM interview visits are ordered start/end contacts on the household
key. EHCVM cross-sectional `vague` and ECVMA seasonal passages are not those
contacts. No new historical input is authoritatively admitted here, nor is
any clock precision, fallback factor, or approved visit ordering changed.

## §4 Invariants

Keep one Date selection per represented country so valid pooled/mixed
membership and the existing best-effort policy for *selected* sources survive.
A typed strict parse finding on a selected Date remains fatal. An explicit
mapping, including an empty mapping, does not query the producer. No
household key means the row cannot consume an automatic Date. No sorting
or re-keying of the monetary frame. Preserve ordinary Country requests,
producer ownership, and existing covered incumbents during an auxiliary
narrow rebuild. Memoize the exact selection/strictness, not a failed
country-wide lookup borrowed by different monetary rows.

## §5 Reuse decision

Extend conversion lookup selection and reuse Country Date admission, parsing,
ID finalization and as-of math. Do not classify new source fields, create a
new backend, fake coverage, or change the build registry.

## §6 Limits

Existing operational Stage and Country compiler dependencies are not made
independent here. Their declared physical inputs remain as before, as does
explicit Make. Nothing in this fix puts any historical survey dates in service.

### Verification

On exact base `67cb1c2e`, seven generated acceptance cases fail and the
existing cold selected strict refusal passes. With the scoped lookup, all
eight cases and the source-free adjacent conversion checks pass (31 total,
two native-marked cases excluded). The same-instance ordinary Date call after
a successful narrow lookup restores default coverage growth. A strict error
unwinds the scope before the next ordinary direct call. The proof retains
real early fresh-short and stale-wider Country file bytes and inode.

No build-registry change. The source-only projection measured 24/24 canonical
table fingerprints, 4/4 tested Niger Country keys, and 10/10 tested Niger
Wave keys changed because Country miss scope lives in the fingerprinted
orchestrator. This is not a hash-neutral change despite unchanged declared
sources and public direct-Country policy.

### Follow-up — distinguish auxiliary #920 rebuild attempts

`Country._report_rebuild` is the existing, excluded diagnostics owner. Its
ordinary history infers repeats from failed growth of the Country cache's
coverage union (#891). A narrow auxiliary Date miss intentionally need not
grow that union, so the first healthy disjoint selection was mistaken for a
repeat. A caller elevating only the repeat diagnostic got nominal FX without
the selected producer ever running. Reuse the existing miss/quiet/changed-gen
rules. Keep the same exact auxiliary selections repeat-detectable, without
mixing them into direct Country history or changing publisher or Date policy.

The precise auxiliary attempt is completed only after an actual successful
Country return. A healthy exact selection can intentionally preserve the
incumbent, so a later request across strictness modes is not a failed rebuild.
An exception does not complete the attempt and the real exact selected retry
still warns. Exact parent fails the first-miss and true-retry controls. The
interim selection partition alone fails the healthy opposite-mode retry.
Final 57 source-free tests pass (two native-marked deselected), including the
existing direct-Country warning cases and all three new generated controls.
