"""Check actual pytest/xdist accounting against a local private manifest."""
from collections import Counter, defaultdict
import os
from pathlib import Path

import pytest

from guarded_shadow import expected_ids, read_private, write_private


def pytest_configure(config):
    if hasattr(config, 'workerinput'):
        return
    if not config.pluginmanager.hasplugin('warnings'):
        raise pytest.UsageError('Shadow execution requires the pytest warning recorder.')
    config.pluginmanager.register(RuntimeAudit(config), '_lsms_shadow_runtime_audit')


class RuntimeAudit:
    def __init__(self, config):
        self.expected = expected_ids(read_private(os.environ['LSMS_SHADOW_EXPECTED']))
        if not self.expected:
            raise pytest.UsageError('Shadow verification needs a nonempty ordered suite.')
        self.output = Path(os.environ['LSMS_SHADOW_RECEIPT'])
        if self.output.exists():
            raise pytest.UsageError('Shadow receipt already exists.')
        self.detail = Path(os.environ['LSMS_SHADOW_DETAIL']) if os.environ.get('LSMS_SHADOW_DETAIL') else None
        if self.detail and (self.detail.exists() or self.detail.parent.stat().st_mode & 0o077):
            raise pytest.UsageError('Shadow comparison details need a new file in a private directory.')
        self.progress = Path(os.environ["LSMS_SHADOW_PROGRESS"]) if os.environ.get("LSMS_SHADOW_PROGRESS") else None
        self.finished = 0
        self.counts = Counter()
        self.phases = defaultdict(set)
        self.outcomes = defaultdict(set)
        self.numprocesses = config.getoption('numprocesses', default=None)

    def _save_progress(self):
        if self.progress:
            temporary = self.progress.with_suffix(".tmp")
            write_private(temporary, {"reported":len(self.phases), "terminal":self.finished,
                          "expected":len(self.expected), "verified_collections":self.counts["verified_collections"]})
            os.replace(temporary, self.progress)

    def _record_collection(self, ids):
        ids = list(ids)
        unique = set(ids)
        self.counts['verified_collections'] += 1
        self.counts['collection_duplicate_ids'] += len(ids) - len(unique)
        self.counts['collection_missing_ids'] += len(self.expected - unique)
        self.counts['collection_unexpected_ids'] += len(unique - self.expected)
        self._save_progress()

    @pytest.hookimpl(optionalhook=True)
    def pytest_xdist_node_collection_finished(self, node, ids):
        self._record_collection(ids)

    def pytest_collection_finish(self, session):
        if not self.numprocesses:
            self._record_collection(item.nodeid for item in session.items)

    def pytest_runtest_logreport(self, report):
        node, phase = report.nodeid, report.when
        if node not in self.expected:
            self.counts['unexpected_report_phases'] += 1
            return
        if phase in self.phases[node]:
            self.counts['duplicate_report_phases'] += 1
        if phase == "teardown" and phase not in self.phases[node]:
            self.finished += 1
        self.phases[node].add(phase)
        if phase == "teardown" and self.finished % 32 == 0:
            self._save_progress()
        if report.failed:
            outcome = 'failed' if phase == 'call' else 'error'
        elif report.skipped:
            outcome = 'xfailed' if getattr(report, 'wasxfail', False) else 'skipped'
        elif phase == 'call':
            outcome = 'xpassed' if getattr(report, 'wasxfail', False) else 'passed'
        else:
            return
        self.outcomes[node].add(outcome)

    @pytest.hookimpl(optionalhook=True)
    def pytest_warning_recorded(self, warning_message):
        if warning_message.category.__name__ == 'UnmarkedS3TestWarning':
            self.counts['unmarked_runtime_credential_fallback'] += 1

    @pytest.hookimpl(trylast=True)
    def pytest_sessionfinish(self, session, exitstatus):
        terminal = {n for n, phases in self.phases.items() if 'teardown' in phases}
        self.counts['reported_nodes'] = len(self.phases)
        self.counts['terminal_nodes'] = len(terminal)
        self.counts['missing_terminal_nodes'] = len(self.expected - terminal)
        self.counts['missing_outcome_nodes'] = len(terminal - self.outcomes.keys())
        self.counts['missing_worker_collections'] = abs((self.numprocesses or 1) - self.counts['verified_collections'])
        priority = ('error','failed','xpassed','xfailed','skipped','passed')
        mapped = {n:next(x for x in priority if x in result) for n,result in self.outcomes.items()}
        outcomes = Counter(mapped.values())
        fail_counters = ('collection_duplicate_ids','collection_missing_ids','collection_unexpected_ids',
                         'unexpected_report_phases','duplicate_report_phases','unmarked_runtime_credential_fallback',
                         'missing_terminal_nodes','missing_outcome_nodes','missing_worker_collections')
        clean = int(exitstatus) == 0 and not any(self.counts[k] for k in fail_counters)
        data = {'expected_nodes':len(self.expected),'pytest_exit':int(exitstatus),'audit_passed':clean,
                'counts':{k:self.counts[k] for k in sorted(set(self.counts)|set(fail_counters))},
                'outcomes':dict(sorted(outcomes.items()))}
        self._save_progress()
        write_private(self.output,data)
        if self.detail:
            write_private(self.detail,{'audit_passed':clean,'outcomes':{n:mapped[n] for n in terminal if n in mapped}})
        if not clean and int(session.exitstatus)==0:
            session.exitstatus=pytest.ExitCode.TESTS_FAILED
