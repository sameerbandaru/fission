import json
from pathlib import Path
import tempfile
import unittest

from verify_all import SECRET_RE, run_checks


class TestVerifyAll(unittest.TestCase):
    def test_missing_evidence_files_fail_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            res = run_checks(tmp)
            self.assertGreater(res["failed"], 0)
            self.assertTrue(any(f["name"].endswith(":exists") for f in res["failures"]))

    def check_change(self, artifact, failure, change):
        # Keep every success flag and summary in place. Only the raw observation changes.
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / f'evidence-{artifact}-live.json'
            data = json.loads(Path(__file__).with_name(path.name).read_bytes())
            change(data)
            path.write_text(json.dumps(data), encoding='utf-8')
            failures = [f['name'] for f in run_checks(tmp)['failures'] if not f['name'].endswith(':exists')]
            self.assertEqual(failures, [failure])

    def test_missing_redis_socket(self):
        self.check_change('redis-vxlan', 'redis-vxlan:same-pids-tcp',
                          lambda d: d['zeroRestartProof']['afterBranchA']['redis-1']['tcpSockets'].pop())

    def test_changed_nats_pid(self):
        self.check_change('nats-vxlan', 'nats-vxlan:same-pids-tcp',
                          lambda d: d['zeroRestartProof']['afterBranchA']['nats-2'].update(pid='999'))

    def test_failed_etcd_trial(self):
        self.check_change('etcd-vxlan', 'etcd-vxlan:20x3-zero-restart',
                          lambda d: d['reliability20x3VMs']['trials'][0].update(ok=False))

    def test_false_median(self):
        self.check_change('redis-vxlan', 'redis-vxlan:20x3-zero-restart',
                          lambda d: d['reliability20x3VMs']['restoreStats'].update(medianMs=1))

    def test_contradictory_wait_reply(self):
        self.check_change('showdown', 'showdown:redis-3way',
                          lambda d: d['redisThreeWayShowdown']['waitSameConn'].update(replicasAcked=2))

    def test_falsely_claimed_rejection(self):
        self.check_change('showdown', 'showdown:redis-3way',
                          lambda d: d['redisThreeWayShowdown']['minReplicasToWrite'].update(response='OK'))

    def test_duplicate_cut(self):
        self.check_change('powercut-matrix', 'powercut-matrix:21-cases',
                          lambda d: d['engines']['etcd']['cases'][1].update(cutMask='1'))

    def test_write_without_quorum(self):
        self.check_change('powercut-matrix', 'powercut-matrix:21-cases',
                          lambda d: d['engines']['nats']['cases'][3].update(writeOk=True))

    def test_wrong_evidence_source(self):
        self.check_change('showdown', 'showdown:source-or-status', lambda d: d.update(evidenceSource='simulated'))

    def test_secret_regex_catches_tokens_and_keys(self):
        samples = [
            "bxd_1234567890abcdef",
            "rgc_65fca5720f46e9ddcbf5",
            "VIRTAX_API_KEY=abc",
            "VIRTAX_TOKEN=xyz",
            "Authorization: Bearer abcdefghijklmnopqrstuvwxyz",
            "-----BEGIN RSA PRIVATE KEY-----",
        ]
        for s in samples:
            self.assertIsNotNone(SECRET_RE.search(s), f"SECRET_RE missed: {s}")


if __name__ == "__main__":
    unittest.main()
