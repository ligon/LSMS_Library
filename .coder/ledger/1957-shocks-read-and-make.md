# Prior art for shock reads and Make selection (GH #1957, items 4 and 8)

Search used git and ripgrep at `41b106c9f`. Inherits [STANDING.md](STANDING.md).

## §1 Task

Apply [ruling Q4](https://github.com/ligon/LSMS_Library/issues/1957#issuecomment-7679993363).
Keep raw parse checks on sources. Judge library-produced tables according
to the declared columns on every serve. Also make a timed-out GNU Make
version check visible to callers of an enrolled independent wave producer.

## §2 Existing machinery

| Base location | Role and tests |
| --- | --- |
| `local_tools.py:1365,2415,2812`, `paths.py:89` | Resolve wave and country outputs to `data_root()` before the read audit. See `test_null_read_guard.py`. |
| `null_read_audit.py:198,430,455` | Site R audits raw reads. Site B checks required columns on the final table. See `test_null_read_guard.py`. |
| `_build_registry.py:266–280` | Both report-only checks are exempt from the build fingerprint. |
| `country.py:7694` | `_owned_wave_contract` verifies paired script/Make declarations and GNU Make. See `test_gh1831_housing_wave_contract.py` and `test_malawi_xs_d50_plot_labor.py`. |

## §3 Definitions

See STANDING §3 and AGENTS.md “The Silent All-Null Read”. A third or
more all-null columns trigger Site R. In Tanzania 2014-15 the three optional
columns HowCoped2, Year and Month are empty by design. On the pinned base a
cold serial strict call returned 8,527 rows. The next call hit Site R on
`Tanzania/var/shocks.parquet`.

## §4 Invariants

Per STANDING §4, a script can write a hashless wave parquet. Identify
standard output locations by resolved path, keeping external parquets
and raw files in the data directory subject to Site R. Preserve Site B
and strict mode. No timeout can count as proof of GNU Make.

## §5 Reuse

Extend `audit_read` at the reporting boundary. Preserve the normal parser,
existing output layouts and declared-column checks. Reuse the version
probe for a bounded retry on timeout. Make an exhausted timeout explicit
and keep unverified commands outside the independent wave path.

## §6 Decisions

Q4 is settled. Verify the strict warm read and cache cost. The existing
independent-wave contract remains the authority on eligibility.
