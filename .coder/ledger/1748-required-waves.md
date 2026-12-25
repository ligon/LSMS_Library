# GH #1748 – A declared wave that produces no output

## §1 Task

A request for two waves must not silently return one because a wave producer
failed to leave a file. A previous country build must not be mistaken for the
new output of a wave. This complements the cooperative locks in #2473. This
change to the loader belongs with the framework rebuild.

## §2 Existing machinery

Search used Git history, ripgrep and the prior review of #2473. See also
`1748-actual-coverage-case.md` and `1748-albania-script-handoff.md`.

- `Country._aggregate_wave_data` saves the original request before expanding
  it for reuse of a country cache (#891). `load_from_waves` knows whether
  each producer completed (#1590), including legitimate empty YAML answers,
  owned empty artifacts and waves with no declaration.
- `run_make_target` observes output identity before and after each invocation.
  Its fallback for a wave may currently take a pre-existing country file after
  a no-op Make invocation. There is already a private handoff for wave scripts.
- The stage path keeps its own list of completed waves. The country publication
  code (#1831) can decline a write when another caller has better coverage.
  The current file on disk therefore need not describe this request.
- The former attempt in `52a0e16d6` introduced a picklable `LostWaveError`.
  Subsequent lock work removed the incomplete check in the finalizer.
  The regression fixtures in `037269960` exercise unproductive scripts,
  no-op build commands and a successful retry.

## §3 Definitions in force

See `STANDING.md`, the cache contract in `AGENTS.md`, the country and wave
declarations, and the schema in `lsms_library/data_info.yml`. A wave may
return a successful empty result. A producer with no output leaves a different
kind of evidence. Country-only producers remain responsible for their output.

## §4 Invariants

Check only requested declarations. A successfully returned zero-row frame
can complete a wave. Do not infer completion from the surviving rows alone.
Keep #1590's coverage of other completed waves, including #1831 publication
arbitration. Keep existing source, date and setup errors. Inspect the wave and
country candidates around each attempt. Read the metadata and payload of
a country candidate on the same descriptor. After publication, decide the
caller’s coverage from the build result alone. Share no state between calls.
A warm hit uses the existing manifest. A missing interview date wave must not silently trigger imputed
dates when a conversion needs the dates.

## §5 Reuse decision

Use the invocation-local completion vector and existing before/after file
identity check. Use the standard domain error module and the existing strict
exception path in the date lookup. Test cold, warm, concurrent, subset and
failed-then-repaired calls, as well as a declared wave with zero rows.

## §6 Decisions

The maintainer approved the refusal and the change to fallback handling.
The shared build fingerprint changes, so all cache effects must be measured
with the framework release candidate.

### Phase 3 – verification

The independent stage and currency probes reproduced a short return on
failed reproduction and a nominal-date fallback on a missing single output.
The stage checks now reject both. An existing readable row on a failed
stage can still be returned under #1590, without earning completed coverage.

A recipe that wrote a file then failed could qualify it through a later
successful no-op. A concurrent country publication covering only A could
also certify a missing B. The replacement tests use actual Make and direct
scripts, and isolate unmarked, explicitly scoped, foreign and omitted
outputs. The #1829 mixed PP/PH control caught an overly broad rejection
of an unchanged, legitimate sibling. A private typed zero-row result can
supply an empty witness for a strict subset. An unmarked empty country file
cannot. The empty-answer test ignores extra waves added only by #891.

At `8cf338653` an integer year passed the physical-scope check but lost
every row during the subsequent string comparison. Seven regression cases
failed and six string controls passed. The fix compares the same year in
the wave and legacy readers and retains the logical label for warm subsets.

At `132bdcdc0`, all 237 selected tests passed across eight files, including
#1829’s single W1 launch for a mixed request, #1288, #381, #1292, and
six legacy target cases. At `763f6fa10`, all 13 year-label cases passed,
including the six earlier failures at the fallback plus the direct Wave
reader. The latter now returns the same text year as the logical visit.

### Publication during the final country fallback

The last Make or script attempt can also see a new country file while
its own producer writes nothing. At `36505fc13` a second process could
supply A alone or supply B from different inputs during a B-only request.
In both cases a new country cache could claim B with the caller's hash.
A Make backend call could even return A. The seven independent timing
failures reproduced on development at `0cd8a9241`.

For a changed live country file, check its stamps and read the data
through one file descriptor. A marked snapshot must match this table's
inputs and cover the original request. Treat it as a read, preserving
its own coverage and audit evidence. An unmarked country producer can
still build a sparse answer. The unchanged incumbent rule (#1288) and
the private output paths remain separate.

All 16 timing cases passed after the change. Four additional cases
failed before the fix and passed afterwards. The eight committed cases
cover matching, short, different-input and unverifiable publications
for both Make and a direct country script. A valid peer covering an
extra, empty wave keeps its original manifest.

A manifest without an input fingerprint cannot verify a concurrent
publication. At `f389bc2ac` the last country attempt rejected such a file,
but the earlier wave fallback accepted one. The new wave case failed
while the four existing controls passed. Both sites now apply the same
test. All 36 selected cases passed on the corrected code.

A transient metadata error can also hide the markers. At `d90ca703f`
the fallback treated that as a legacy output. The independent check
failed one schema read on each of five publications, leaving the
decoder free to succeed. Both attempts accepted a different input key
or a missing key. The final fallback also accepted a file covering
only the other visit. Each of the five controls passed without the fault.

Require a parsed footer before accepting the decoded result. Check for a
payload error first so a producer that writes broken bytes still raises
its original exception. The new tests cover both attempts. Before the
change both transient failures went undetected and both broken payloads
raised `ArrowInvalid`. With the fix, all four tests and the other 76
selected fallback and recovery checks pass.
