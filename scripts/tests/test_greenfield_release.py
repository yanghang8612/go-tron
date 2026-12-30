"""Greenfield fences and systemd handoff, without a live service."""
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from scripts import mainnet_release as release


class GreenfieldReleaseTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.data = Path(directory.name) / 'datadir'
        self.args = [str(release.CURRENT), '--datadir', str(self.data)]

    def test_fresh_and_journal_layouts(self):
        release.check_layout(self.data, self.args)
        (self.data / 'gtron/journal').mkdir(parents=True)
        for mode in ('archive', 'full', 'blocks', 'minimal'):
            release.check_layout(self.data, self.args + ['--prune.mode', mode])
        release.check_layout(self.data, self.args + ['--history.cross-block-dedup=true'])

    def test_history_markers_and_migration_fences(self):
        history = self.data / 'gtron/history'
        history.mkdir(parents=True)
        with self.assertRaisesRegex(RuntimeError, 'fresh genesis'):
            release.check_layout(self.data, self.args)
        history.rmdir()
        for path in [history, self.data.parent / 'DIRECT_HISTORY_REQUIRED.json',
                     self.data / 'HISTORY_STAGING_READER_REQUIRED.json',
                     self.data.parent / 'HISTORY_SHARED_CHUNKS_REQUIRES_READER_V3.json',
                     self.data.parent / 'HISTORY_STAGING_STORAGE_HANDOFF.json',
                     self.data.parent / 'MIGRATION_IN_PROGRESS.json']:
            path.symlink_to('missing')
            with self.assertRaisesRegex(RuntimeError, 'snapshot bootstrap'):
                release.check_layout(self.data, self.args)
            path.unlink()

    def test_retired_flags_or_second_datadir_rejected(self):
        for flags in (['--prune.mode', 'snap'], ['--prune.mode=snap'],
                      ['--history.reference-container=true'], ['--history.reference-container'],
                      ['--datadir=/other']):
            with self.assertRaises(RuntimeError):
                release.check_layout(self.data, self.args + flags)

    def test_new_unit_flags_require_stopped_or_matching_process(self):
        def pre(command):
            return '{ path=/usr/bin/python3 ; argv[]=/usr/bin/python3 -B %s ; ignore_errors=no }' % command

        props = dict(ActiveState='active', MainPID='42', User='java-tron', Group='java-tron',
                     ExecStartPre=pre(release.SPACE_GUARD + ' check') + '\n' + pre(release.HELPER + ' check-service'),
                     ExecStart='{ path=%s ; argv[]=%s --prune.mode archive ; ignore_errors=no }'
                     % (release.CURRENT, ' '.join(self.args)))
        with mock.patch.object(release, 'DATADIR', self.data), \
             mock.patch.object(release, 'show', return_value=props), \
             mock.patch.object(release.os.path, 'lexists', return_value=True), \
             mock.patch.object(release, 'read_pin', return_value=('exe', 'revision', 'sha')), \
             mock.patch.object(release, 'proc_identity', return_value=('exe', self.args)):
            with self.assertRaisesRegex(RuntimeError, 'running process differs'):
                release.inspect()
            props.update(ActiveState='inactive', MainPID='0')
            self.assertEqual(release.inspect()['argv'][-2:], ['--prune.mode', 'archive'])
            valid = props['ExecStartPre']
            for broken in (valid.replace('ignore_errors=no', 'ignore_errors=yes'),
                           valid.replace('check-service', 'check-deploy'), valid + valid):
                props.update(ExecStartPre=broken)
                with self.assertRaises(RuntimeError):
                    release.inspect()
            props.update(ExecStartPre='')
            with self.assertRaisesRegex(RuntimeError, 'guard'):
                release.inspect()

    def test_private_release_lock_rejects_untrusted_files_and_releases_fd(self):
        with mock.patch.object(release.os, 'open', return_value=42), \
             mock.patch.object(release.os, 'close') as close, \
             mock.patch.object(release.os, 'fstat') as fstat, \
             mock.patch.object(release.fcntl, 'flock') as flock:
            for mode, uid, links in ((0o100644, 0, 1), (0o100600, 1003, 1),
                                     (0o100600, 0, 2), (0o040600, 0, 1)):
                fstat.return_value = mock.Mock(st_mode=mode, st_uid=uid, st_nlink=links)
                with self.assertRaisesRegex(RuntimeError, 'unsafe release lock'), release.release_lock():
                    self.fail('unsafe lock accepted')
            flock.assert_not_called()
            fstat.return_value = mock.Mock(st_mode=0o100600, st_uid=0, st_nlink=1)
            with release.release_lock():
                flock.assert_called_once_with(42, release.fcntl.LOCK_EX | release.fcntl.LOCK_NB)
                self.assertEqual(close.call_count, 4)
            self.assertEqual(close.call_count, 5)

    def test_pin_rejects_foreign_targets_and_changed_binary(self):
        with mock.patch.object(release, 'require_release_directory'), \
             mock.patch.object(release.os, 'readlink') as readlink, \
             mock.patch.object(release.Path, 'lstat', return_value=mock.Mock(st_uid=0)), \
             mock.patch.object(release, 'root_sha') as sha:
            target = 'gtron.' + 'a' * 40 + '.' + 'b' * 64
            for invalid in ('../' + target, target.replace('gtron.', 'gtron-nile.'), target[:-1]):
                readlink.return_value = invalid
                with self.assertRaisesRegex(RuntimeError, 'release pin'):
                    release.read_pin()
            sha.assert_not_called()
            readlink.return_value = target
            sha.return_value = 'c' * 64
            with self.assertRaisesRegex(RuntimeError, 'SHA differs'):
                release.read_pin()
            sha.return_value = 'b' * 64
            self.assertEqual(release.read_pin(), (str(release.RELEASES / target), 'a' * 40, 'b' * 64))

    def test_real_atomic_release_switch(self):
        root = self.data.parent
        current = root / 'gtron.current'
        with mock.patch.object(release, 'CURRENT', current), mock.patch.object(release, 'RELEASES', root), \
             mock.patch.object(release, 'require_release_directory'):
            for name in ('first', 'next', 'first'):
                release.select_release(root / name)
                self.assertEqual(current.readlink(), Path(name))
            self.assertEqual(list(root.iterdir()), [current])
