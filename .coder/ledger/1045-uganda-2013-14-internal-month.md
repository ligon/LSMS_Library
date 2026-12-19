# Uganda #1045 — internal calendar month without a public date

Base is characterization b31b837c4db9bbd365748c63fcb51bf4dcf3738f,
whose production tree matches hosted 1123ff278a988a77447e02d8a1921cec8a3b6e23.
The prior-art floor is Git and ripgrep. Inherit .coder/ledger/STANDING.md
and .coder/ledger/1045-calendar-inventory.org. The #1434 2015–16
cover bridge and #1799 public-date rules are separate.

## Existing machinery and decision

- Uganda/2013-14/_/shocks.py admits only rows with a reported h16q2y,
  parses the cooked h16q02a labels with pandas %B before the inner
  HHID join to this wave's own GSEC1, and computes signed differences
  of month periods. A blank month on either side does not replace the
  reported shock year with a date or a constructed month. See the
  predecessor's full cooked-output characterization.
- The existing Gregorian cover-date ruling in Uganda/_/CONTENTS.org,
  “The eight existing household covers record a civil date,” is about
  interview_date. Its partial-date imputation does not apply to this
  operand. The 2015–16 note says the AGSEC1-linked records “now use
  AGSEC1's hh -> HHID pair and its own date,” so don't generalize the
  2013–14 own-cover join. The country TODO/WAITING/LOGBOOK entries and
  read-time coping policy do not grant new behavior.
- _build_registry._closure_parts already handles tagged roots, their
  normalized source and the transitive build closure. Its ordinary
  import walk deliberately excludes parse_datetime, since otherwise
  Wave.grab_data brings the calendar parser into every table. Adding
  global shocks to CALENDAR_TABLES would be a corpus-wide change in
  shock registration. Instead an explicit root digest is appended to
  the existing script-path Wave._input_hash only for
  (Uganda, 2013-14, shocks, h16q02a). No absent token is added for
  any other consumer. Static tests bind this one declaration to the
  exact script and call parameters and check three negative scopes.
- The producer passes the month number from the exact legacy admission
  to the shared month parser, refuses disagreement, and restores the
  dtype before the existing period construction. Do not call the
  parser's date branch. It would fill a missing month and apply calendar
  year limits that do not govern the cooked reported year. No public
  date or derivation key is added. Reporting describes attempted month
  operands at the existing pre-cover-merge position.
- Reuse wave_datetime_audit, to_parquet(datetime_audit=...),
  _replay_wave_stamp, the Country warm gates, and strict Make's
  prepared-wave report assembly. The old standalone full country
  compiler need not gain a new report implementation. The scope is this
  private candidate, not a native-data or general clock migration.

## Verification

Only invented frames and metadata-only hashes under a private root
are in scope. The actual script's typed observation output and legacy
strict refusal cases remain asserted. A two-wave Uganda-shaped fixture
supplies invented operands to the actual changed script and exercises
stock default and strict Country/GNU Make orchestration, including
warm replay and negative-wave selection. No real survey files, cache
sources, hosted CI, or shared writes are part of this task.

A producer-file change and a later parser-only change are separate
invalidation events. The existing whole-wave Python hashing can move
other Uganda 2013–14 tables on the producer change. The explicit root
makes a later parser-only change reach just the selected shock wave
and Uganda's compiled shocks beyond the pre-existing interview-date
scope. Test that distinction using the real hash path, not an assumption
about unchanged observation payload.

Metadata-only candidate-versus-precursor census: 28/28 Uganda country
hashes move, and 20/149 Uganda wave/table hashes move, all in 2013–14.
All 28 sampled global build-transform hashes are identical. For the three
tested country tables, Malawi (18 wave/table hashes) and Niger (10) are
unchanged. The separate parser-mutation test changes only the exact
shock-month wave and Uganda shocks country hash plus the existing
calendar-table digest in its sampled scope.
