"""The mainnet entrypoint must not build after a broken verification."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / 'start.sh'
REMOTE = 'a' * 40


class StartMainnetTests(unittest.TestCase):
    def run_start(self, verify_status, guard_status=0, service="gtron.service", build_success=False):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repo = root / 'go-tron'
            (repo / '.git').mkdir(parents=True)
            fake_bin = root / 'bin'
            fake_bin.mkdir()

            def fake(name, body):
                path = fake_bin / name
                path.write_text('#!/bin/sh\n' + body + '\n')
                path.chmod(0o755)

            fake('git', 'case "$1" in rev-parse) echo ' + REMOTE +
                 ';; symbolic-ref) echo master;; esac\nexit 0')
            fake('sudo', 'printf \'%s\\n\' "$*" >> "$MOCK_CALLS"\n'
                 'case "$*" in *"systemctl show"*) echo ActiveState=active; echo MainPID=23;; esac\n'
                 'case "$*" in *" deploy "*) printf "deploy-arg=<%s>\\n" "$@" >> "$MOCK_CALLS";; esac\n'
                 'case "$*" in *" check-deploy") exit "$MOCK_GUARD_STATUS";; esac\n'
                 'case "$*" in *" verify --source "*) '
                 'if [ "$MOCK_VERIFY_STATUS" = 4 ]; then '
                 'if [ ! -f "$MOCK_SECOND_VERIFY" ]; then touch "$MOCK_SECOND_VERIFY"; exit 4; fi; '
                 'exit 0; fi; exit "$MOCK_VERIFY_STATUS";; esac\nexit 0')
            fake('python3', 'echo "$*" >> "$MOCK_CALLS"')
            fake('flock', 'exit 0')
            fake('systemctl', 'exit 0')
            fake('curl', 'exit 0')
            fake('make', 'echo "make $*" >> "$MOCK_CALLS"\n'
                 '[ "$MOCK_BUILD_SUCCESS" = 1 ] || exit 7\n'
                 'for arg in "$@"; do case "$arg" in GOBIN=*) '
                 'out="${arg#GOBIN=}"; mkdir -p "$out"; '
                 'printf "#!/bin/sh\\nexit 0\\n" > "$out/gtron"; '
                 'chmod +x "$out/gtron";; esac; done\nexit 0')
            fake('sha256sum', 'echo "' + 'b' * 64 + '  $1"')
            env = os.environ.copy()
            env['SERVICE_NAME'] = service
            shared = repo / 'build/bin/gtron'
            shared.parent.mkdir(parents=True)
            shared.write_text('untouched')
            releases = root / 'releases'
            releases.mkdir()
            others = [releases / ('gtron.' + str(i) * 40 + '.' + 'f' * 64) for i in range(7)]
            for other in others:
                other.write_text('untouched')
            env.update({'APP_ROOT': str(root), 'REPO_DIR': str(repo),
                        'STATE_FILE': str(root / 'deployed.rev'),
                        'LOCK_FILE': str(root / 'start.lock'),
                        'LOG_FILE': str(root / 'start.log'),
                        'RELEASE_DIR': str(root / 'releases'),
                        'MOCK_CALLS': str(root / 'calls'),
                        'MOCK_SECOND_VERIFY': str(root / 'second-verify'),
                        'MOCK_VERIFY_STATUS': str(verify_status),
                        'MOCK_BUILD_SUCCESS': '1' if build_success else '0',
                        'MOCK_GUARD_STATUS': str(guard_status),
                        'PATH': str(fake_bin) + os.pathsep + env['PATH']})
            result = subprocess.run(['/bin/bash', str(SCRIPT)], cwd=str(root), env=env,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    timeout=15, check=False)
            state = (root / 'deployed.rev').read_text() if (root / 'deployed.rev').exists() else None
            calls = (root / 'calls').read_text() if (root / 'calls').exists() else ''
            self.assertEqual(shared.read_text(), 'untouched')
            for other in others:
                self.assertEqual(other.read_text(), 'untouched')
            if service == 'gtron-nile' and result.returncode == 0:
                current = releases / 'gtron-nile.current'
                self.assertEqual(os.readlink(current), 'gtron-nile.' + REMOTE + '.' + 'b' * 64)
                self.assertTrue(os.access(current, os.X_OK))
            return result.returncode, result.stdout.decode('utf-8', 'replace'), state, calls

    def test_verified_running_source_repairs_stale_record_without_build(self):
        status, output, state, calls = self.run_start(0)
        self.assertEqual(status, 0, output)
        self.assertEqual(state, REMOTE + '\n')
        self.assertIn('verify --source ' + REMOTE, calls)
        self.assertNotIn('make ', calls)
        self.assertNotIn(' restart ', calls)

    def test_broken_helper_or_guard_fails_closed(self):
        status, output, state, calls = self.run_start(1)
        self.assertNotEqual(status, 0, output)
        self.assertIsNone(state)
        self.assertNotIn('make ', calls)

    def test_only_distinct_source_enters_build(self):
        status, output, state, calls = self.run_start(3)
        self.assertNotEqual(status, 0, output)  # the fake build stops here
        self.assertIsNone(state)
        self.assertIn('make zksnark-deps', calls)

    def test_same_source_unhealthy_restarts_then_strictly_verifies(self):
        status, output, state, calls = self.run_start(4)
        self.assertEqual(status, 0, output)
        self.assertEqual(state, REMOTE + '\n')
        self.assertEqual(calls.count('verify --source ' + REMOTE), 2)
        self.assertIn('systemctl restart gtron.service', calls)
        self.assertNotIn('make ', calls)

    def test_migration_guard_failure_blocks_all_deployment_paths(self):
        status, output, state, calls = self.run_start(3, guard_status=1)
        self.assertNotEqual(status, 0, output)
        self.assertIsNone(state)
        self.assertNotIn('verify --source', calls)
        self.assertNotIn('make ', calls)

    def test_service_aliases_use_same_guarded_publication(self):
        for service in ('gtron', 'gtron.service'):
            status, output, state, calls = self.run_start(3, service=service, build_success=True)
            self.assertEqual(status, 0, output)
            self.assertEqual(state, REMOTE + '\n')
            self.assertIn('check-deploy', calls)
            args = [line[len('deploy-arg=<'):-1] for line in calls.splitlines()
                    if line.startswith('deploy-arg=<')]
            self.assertEqual(args[:8], ['-n', '/usr/bin/python3', '-B',
                '/usr/local/libexec/gtron-mainnet-release.py', 'deploy',
                '--source', REMOTE, '--candidate'])
            self.assertTrue(args[8].endswith('/gtron'), args)
            self.assertEqual(args[9:], ['--sha256', 'b' * 64])

    def test_nile_release_is_isolated_from_mainnet(self):
        status, output, state, calls = self.run_start(3, service='gtron-nile', build_success=True)
        self.assertEqual(status, 0, output)
        self.assertEqual(state, REMOTE + '\n')
        self.assertIn('check-unit gtron-nile.service', calls)
        self.assertIn('systemctl restart gtron-nile.service', calls)
        self.assertNotIn('verify --source', calls)

    def test_deploy_skips_full_test_suite_even_if_run_tests_env_is_set(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repo = root / 'go-tron'
            (repo / '.git').mkdir(parents=True)
            fake_bin = root / 'bin'
            fake_bin.mkdir()

            def fake(name, body):
                path = fake_bin / name
                path.write_text('#!/bin/sh\n' + body + '\n')
                path.chmod(0o755)

            fake('git', 'case "$1" in rev-parse) echo ' + REMOTE +
                 ';; symbolic-ref) echo master;; esac\nexit 0')
            fake('sudo', 'case "$*" in *" check-deploy") exit 0;; '
                 '*" verify --source "*) exit 3;; esac\nexit 0')
            fake('flock', 'exit 0')
            fake('systemctl', 'exit 0')
            fake('curl', 'exit 0')
            fake('make', 'echo "make $*" >> "$MOCK_CALLS"\n'
                 'for arg in "$@"; do case "$arg" in GOBIN=*) '
                 'out="${arg#GOBIN=}"; mkdir -p "$out"; '
                 'printf "#!/bin/sh\\nexit 0\\n" > "$out/gtron"; '
                 'chmod +x "$out/gtron";; esac; done\nexit 0')
            fake('sha256sum', 'echo "' + 'b' * 64 + '  $1"')
            env = os.environ.copy()
            env.update({'APP_ROOT': str(root), 'REPO_DIR': str(repo),
                        'STATE_FILE': str(root / 'deployed.rev'),
                        'LOCK_FILE': str(root / 'start.lock'),
                        'LOG_FILE': str(root / 'start.log'),
                        'RELEASE_DIR': str(root / 'releases'),
                        'MOCK_CALLS': str(root / 'calls'),
                        'RUN_TESTS': '1',
                        'PATH': str(fake_bin) + os.pathsep + env['PATH']})
            result = subprocess.run(['/bin/bash', str(SCRIPT)], cwd=str(root), env=env,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    timeout=15, check=False)
            calls = (root / 'calls').read_text() if (root / 'calls').exists() else ''
            self.assertEqual(result.returncode, 0, result.stdout.decode('utf-8', 'replace'))
            self.assertIn('make zksnark-deps', calls)
            self.assertIn('gtron-sapling', calls)
            self.assertNotIn('test-sapling', calls)


if __name__ == '__main__':
    unittest.main()
