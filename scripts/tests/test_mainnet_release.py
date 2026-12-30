"""Focused release-contract and rollback tests without touching systemd."""

import importlib.util
import io
import tempfile
from pathlib import Path
import subprocess
import unittest
from unittest import mock


SPEC = importlib.util.spec_from_file_location(
    'mainnet_release', Path(__file__).parents[1] / 'mainnet_release.py')
release = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(release)

SOURCE = 'a' * 40
OLD_SOURCE = 'b' * 40
SHA = '1' * 64
OLD_SHA = '2' * 64
OLD_BINARY = str(release.RELEASES / ('gtron.' + OLD_SOURCE + '.' + OLD_SHA))
NEW_BINARY = str(release.RELEASES / ('gtron.' + SOURCE + '.' + SHA))


def old_state():
    return {'binary': OLD_BINARY, 'sha': OLD_SHA, 'source': OLD_SOURCE,
            'argv': [str(release.CURRENT), '--datadir', str(release.DATADIR), '--prune.mode=archive'],
            'active': True, 'active_state': 'active', 'main_pid': 41}


class MainnetReleaseTests(unittest.TestCase):
    def test_health_wait_rejects_pid_change_before_timeout(self):
        values = iter(({'ActiveState': 'active', 'MainPID': '41'},
                       {'ActiveState': 'active', 'MainPID': '42'}))
        with mock.patch.object(release, 'show', side_effect=lambda *args: next(values)), \
                mock.patch.object(release, 'proc_identity', return_value=('/binary', ['/binary'])), \
                mock.patch.object(release, 'proc_exe_fingerprint', return_value=(1, 2, 3, 4)), \
                mock.patch.object(release, 'proc_sha', return_value='a' * 64) as sha, \
                mock.patch.object(release, 'wallet_head', side_effect=RuntimeError('API warming')), \
                mock.patch.object(release.time, 'sleep'):
            with self.assertRaisesRegex(RuntimeError, 'PID changed'):
                release.wait_healthy('/binary', 'a' * 64, ['/binary'], timeout=43200)
        sha.assert_called_once()

    def test_health_wait_hashes_once_during_warmup_and_again_on_acceptance(self):
        heads = iter((RuntimeError('API warming'), 123))
        def wallet():
            value = next(heads)
            if isinstance(value, Exception):
                raise value
            return value
        with mock.patch.object(release, 'show', return_value={'ActiveState': 'active', 'MainPID': '41'}), \
                mock.patch.object(release, 'proc_identity', return_value=('/binary', ['/binary'])), \
                mock.patch.object(release, 'proc_exe_fingerprint', return_value=(1, 2, 3, 4)), \
                mock.patch.object(release, 'proc_sha', return_value='a' * 64) as sha, \
                mock.patch.object(release, 'wallet_head', side_effect=wallet), \
                mock.patch.object(release.time, 'sleep'):
            self.assertEqual(release.wait_healthy('/binary', 'a' * 64, ['/binary'], timeout=60), 41)
        self.assertEqual(sha.call_count, 2)

    def test_wallet_probe_reads_small_node_info_and_rejects_missing_head(self):
        class Response(io.BytesIO):
            status = 200

        with mock.patch.object(release.urllib.request, 'urlopen',
                               return_value=Response(b'{"currentBlock":16566121}')) as request:
            self.assertEqual(release.wallet_head(), 16566121)
            self.assertEqual(request.call_args[0][0], release.HEALTH)
        for data in (b'{"currentBlock":0}', b'{"currentBlock":true}',
                     b'{"currentBlock":16566121}' + b' ' * (1 << 20)):
            with mock.patch.object(release.urllib.request, 'urlopen',
                                   return_value=Response(data)):
                with self.assertRaises(RuntimeError):
                    release.wallet_head()

    def test_old_systemd_exec_serialization_and_repeated_pre_lines(self):
        raw = ('ExecStart={ path=' + OLD_BINARY + ' ; argv[]=' + OLD_BINARY +
               ' --p2p.port=18890 ; ignore_errors=no ; start_time=[Mon 2026-09-21 02:42:11 UTC] ; '
               'stop_time=[n/a] ; pid=17902 ; code=(null) ; status=0/0 }')
        self.assertEqual(release.systemd_exec(raw[len('ExecStart='):]),
                         (OLD_BINARY, [OLD_BINARY, '--p2p.port=18890']))
        output = ('ExecStartPre={ path=/usr/bin/python3 ; argv[]=/usr/bin/python3 ' +
                  release.SPACE_GUARD + ' check ; ignore_errors=no }\n' +
                  'ExecStartPre={ path=/usr/bin/python3 ; argv[]=/usr/bin/python3 ' +
                  release.HELPER + ' check-service ; ignore_errors=no }\n')
        with mock.patch.object(release, 'command', return_value=output):
            props = release.show('ExecStartPre')
        self.assertEqual(props['ExecStartPre'].count('ExecStartPre='), 0)
        self.assertEqual(props['ExecStartPre'].count(release.SPACE_GUARD), 1)
        self.assertEqual(props['ExecStartPre'].count(release.HELPER), 1)

    def test_verify_classifies_missing_different_and_unhealthy(self):
        for state in (None, old_state()):
            with mock.patch.object(release, 'inspect', return_value=state):
                with self.assertRaises(release.SourceDifferent):
                    release.verify(SOURCE)
        with mock.patch.object(release, 'inspect', return_value=old_state()), \
             mock.patch.object(release, 'wallet_head', side_effect=RuntimeError('API down')):
            with self.assertRaises(release.SameSourceUnhealthy):
                release.verify(OLD_SOURCE)
        with mock.patch.object(release, 'inspect', side_effect=RuntimeError('guard denied')):
            with self.assertRaisesRegex(RuntimeError, 'guard denied'):
                release.verify(SOURCE)

    def test_candidate_path_digest_and_symlink(self):
        with tempfile.TemporaryDirectory() as root, mock.patch.object(release, 'REPO', Path(root)):
            path = Path(root) / 'build/deploy.test/gtron'
            path.parent.mkdir(parents=True)
            path.write_bytes(b'candidate')
            digest = release.hashlib.sha256(b'candidate').hexdigest()
            self.assertEqual(release.candidate_bytes(path, digest), b'candidate')
            with self.assertRaisesRegex(RuntimeError, 'SHA differs'):
                release.candidate_bytes(path, SHA)
            with self.assertRaisesRegex(RuntimeError, 'outside'):
                release.candidate_bytes(Path(root) / 'gtron', digest)
            path.rename(path.with_name('original'))
            path.symlink_to('original')
            with self.assertRaises(OSError):
                release.candidate_bytes(path, digest)

    def test_pinned_flags_and_sha_rechecked_before_start(self):
        args = old_state()['argv']
        with mock.patch.object(release, 'check_layout'), mock.patch.object(release, 'select_release'), \
             mock.patch.object(release, 'read_pin', return_value=(NEW_BINARY, SOURCE, SHA)) as pin, \
             mock.patch.object(release, 'unit_config', return_value=({}, args + ['--dev'])), \
             mock.patch.object(release, 'command') as command:
            with self.assertRaisesRegex(RuntimeError, 'flags changed'):
                release.start_pinned(NEW_BINARY, SOURCE, SHA, args, 180)
            pin.return_value = (NEW_BINARY, SOURCE, OLD_SHA)
            with self.assertRaisesRegex(RuntimeError, 'pin changed'):
                release.start_pinned(NEW_BINARY, SOURCE, SHA, args, 180)
            command.assert_not_called()

    def test_restore_rechecks_old_binary(self):
        old = old_state()
        with mock.patch.object(release, 'root_sha', return_value=SHA) as digest, \
             mock.patch.object(release, 'start_pinned') as start:
            with self.assertRaisesRegex(RuntimeError, 'rollback binary'):
                release.restore(old)
            start.assert_not_called()
            digest.return_value = OLD_SHA
            release.restore(old)
            start.assert_called_once_with(OLD_BINARY, OLD_SOURCE, OLD_SHA, old['argv'], 180)

    def exercise_deploy(self, old, failure=None, fresh=False):
        calls = []
        def command(argv, timeout):
            calls.append(argv)
            if argv[0] == '/usr/bin/git':
                return SOURCE
            if argv[0] == '/data/go/bin/go':
                return ('\tvcs.revision=' + SOURCE + '\n\t-tags=sapling\n\tCGO_ENABLED=1\n'
                        '\tGOOS=linux\n\tGOARCH=amd64\n')
            if failure == 'stop' and argv[1] == 'stop' and calls.count(argv) == 1:
                raise subprocess.TimeoutExpired(argv, timeout)
            return ''
        with mock.patch.object(release, 'inspect', return_value=old), \
             mock.patch.object(release, 'unit_config', return_value=({}, old_state()['argv'])), \
             mock.patch.object(release, 'command', side_effect=command), \
             mock.patch.object(release, 'candidate_bytes', return_value=b'candidate'), \
             mock.patch.object(release, 'install_release', return_value=NEW_BINARY), \
             mock.patch.object(release, 'start_pinned', return_value=100,
                               side_effect=RuntimeError('start failed') if failure == 'start' else None):
            return release.deploy(SOURCE, '/candidate', SHA, fresh_state_no_rollback=fresh)

    def test_stop_and_start_failure_restore_previous_pin(self):
        for failure in ('stop', 'start'):
            old = old_state()
            with mock.patch.object(release, 'restore') as restore:
                with self.assertRaises((RuntimeError, subprocess.TimeoutExpired)):
                    self.exercise_deploy(old, failure)
                restore.assert_called_once_with(old, health_timeout=None)

    def test_first_install_and_fresh_failure_never_roll_back(self):
        self.assertEqual(self.exercise_deploy(None)['pid'], 100)
        old = dict(old_state(), active=False, active_state='inactive', main_pid=0)
        for state in (None, old):
            with mock.patch.object(release, 'restore') as restore:
                with self.assertRaisesRegex(RuntimeError, 'old binary was not restored'):
                    self.exercise_deploy(state, 'start', fresh=bool(state))
                restore.assert_not_called()

    def test_fresh_activation_requires_stopped_service(self):
        for state, pid in [('active', 41), ('activating', 0), ('inactive', 42)]:
            with self.assertRaisesRegex(RuntimeError, 'already stopped'):
                self.exercise_deploy(dict(old_state(), active_state=state, main_pid=pid), fresh=True)
