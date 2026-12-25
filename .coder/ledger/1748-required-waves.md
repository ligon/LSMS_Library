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
arbitration. Keep existing source, date and setup errors. No extra live file
inspection and no state shared across callers. A warm hit uses the existing
manifest. A missing interview date wave must not silently trigger imputed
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

Record the targeted runs and the combined framework comparison here.
