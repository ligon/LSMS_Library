# #1928 optional project reader remote in subprocesses

## 1. Task

On exact head 57feb26d, the ten protected-only generated failures in the
Nigeria Country-script and Malawi wave-publication fixtures are reproduced
without network calls by supplying an invented reader config in an isolated
root. Child import fails because a valid no-remote DVC repo is given a
partial `ligonresearch_s3` override. Presence of `.dvc/config` does not
establish a named remote or its URL.

## 2. Prior art

Exact Git and ripgrep, plus the installed locked DVC Config implementation.
See the standing and #1032 read-only runtime ledgers and the #1045 synthetic
subprocess fixture note. Reuse DVC's layered Config, `RuntimeDVCFileSystem`,
`_build_dvcfs`, `refresh_s3_credentials`, and the explicit-key tests in
`test_s3_credential_precedence.py`. The producer helper keeps the normal
child environment and exact checkout identity.

## 3. Definitions and invariants

The dedicated reader settings complete an existing named remote rather
than creating a route. Another configured remote does not imply this
one. Keep the existing absence-of-repo behavior, real explicit settings
and fallback precedence for the declared reader, and URL resolution from
DVC's normal configuration layers. The authored source is neither
modified nor queried remotely. Leave real config errors to the original
DVC caller when it initializes its repo.

## 4. Reuse decision

Ask DVC's own local configuration loader whether the named remote has a
URL before applying the override or refreshing the reader. Do not install
credentials, parse a second INI dialect, change subprocess permissions or
turn off normal authentication in the tests or CI.

## 5. Verification

Check missing, no-remote, other-remote and layer-supplied reader cases.
Repeat the exact generated reproductions with invented settings, the
ordinary no-data group, and the existing reader/runtime compatibility
tests. No provider, credential contents from the real project, or protected
log access.

## 6. Open questions

This does not diagnose the three separate Malawi label and derivation
tests. Keep their evidence and decisions independent.

— Sue
