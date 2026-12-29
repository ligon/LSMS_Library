# Prior-Art Ledger — #2095, household identity on a retried wave

**Search tier used**  ripgrep and git, the Uganda producer rehearsal and the
parallel country income review. Inherits STANDING.md.

## §1 Task, restated

The Uganda wave earnings script returns a household index without a visit.
Check that a physical wave read through Make assigns the correct logical visit
before panel keys are built and published. Keep multi-visit folders explicit.

## §2 Existing machinery

| Symbol at 60ea6d443 | Contract | Use |
| --- | --- | --- |
| `check_adding_t` in `country.py:3285` | ordinary wave readers attach the visit | compare |
| `read_output` in `country.py:9721` | validates the caller's output or a peer's file before use | extend only the legacy physical wave branch |
| `_logical_folder_visits` in `country.py:706` | physical folder to set of visits | reuse for a single visit |
| `_declared_index_levels` in `country.py:13432` | read the requested grain | require household and visit |
| `normalize_wave_frame` in `country.py:9333` | walks IDs before index repair | preserve order |
| `local_tools.id_walk` and `tests/test_id_walk.py` | distinguish raw, mapped and mixed states | leave semantics alone |

## §3 Definitions and conventions in force

STANDING.md §3, `lsms_library/data_info.yml`, Uganda CONTENTS.org #772 and
#1062, and #1245 on the ID walk. The 2019–20 earnings output uses `i` and
enterprise income uses the legacy `j`. Both enter the country producer as
`i` after index mapping. #1748 covers evidence of lost visits.

## §4 Invariants and assumptions

STANDING.md §4 and #1288 apply. Preserve a supplied visit in a column or index,
the existing country-candidate and empty-frame checks, the cache coverage
manifest and the peer writer's evidence. Test with a real Make retry, an
already-walked operand, unlabelled output in a shared folder and repeated
reads. Compare cache fingerprints before proposing a merge.

## §5 Reuse decision

Supply an unambiguous physical visit at the existing point that lifts a
column to the index. Reject a household file that cannot establish its
visit in a shared folder. The separate income compiler check protects the
union of already-written siblings.

## §6 Open questions for the human

Review the corpus-wide rebuild cost with #2624 and #2625 and the treatment
of ambiguous shared-folder files after checking the synthetic and data tests.

The maintainer approved the shared correction and the separate income check in
the same reviewed rebuild as #2624 and #2625. Review found that a retry can
also carry the household key in a column. Move either key into the index when
supplied uniquely. Refuse null or missing household keys before the walk and
before grouping the income operands. The regression uses the same original
household code in two visits with distinct panel destinations.

The real Makefile test showed a second route. The parent refused the
untagged shared-folder rows, but its nested country build had already
published them. Both ordinary script reads and physical retries now use
the same check before assigning visits. No YAML or country-level result
enters this check. Assert both the refusal and absence of a new country
file on a cold start.
