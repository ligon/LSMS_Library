# #1045 | Niger 2018–19 local stated-age conversion guard

## §1 Task

Repair only the Niger 2018–19 household_roster pre-conversion of stated
age so the existing missing-report DOB/nominal fallbacks can run for a
numeric overflow. The shared age estimator and other callers stay intact.

## §2 Existing machinery

Reuse 2018-19/_/mapping.py household_roster, its S01 stack, local_tools
age_handler, and the own S00 Gregorian strict DATE parser. See
1045-niger-roster-cover-clock.md and STANDING.md. Existing tests in
test_gh1045_niger_roster_clock.py establish precise own-cover behavior.
The independently verified local pre-cast is earlier than the separate
broad shared helper fix and therefore needs no such prerequisite.

## §3 Definitions and scope

Niger CONTENTS documents this release's French birth month words, own
visit-1 s00q23a, distinct 2018-only ##N/A## timestamp and natural
absence. The same-person roster source, timestamps and 9999 age
sentinel remain unchanged. No new validity range or age estimator.

## §4 Preserve

Catch only OverflowError while performing the existing int(float)
sentinel check in Niger 2018-19. Missing or unusable stated years
use the existing own DOB and cover fallback. Finite values and other
error paths retain their prior interpretation. The strict DATE report,
its fatal invalid clock, IDs, tables, 2021-22, employment and #1927
are not part of this change.

## §5 Evidence

Use invented S01 and S00 through the stock Wave, compare the current
roster index and clean/fallback ages, and verify cold and fresh warm
strict and report behavior. Verify no dependency on the broader
shared helper delta, no native exposure claim and no publication.
