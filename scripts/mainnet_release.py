#!/usr/bin/env python3
"""Root-owned release helper. Install a reviewed copy in /usr/local/libexec.

The only mutable mainnet selection is a root-owned symlink. Its target pins
both the source and the complete binary SHA. The root-managed unit owns argv.
"""
import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import stat
import subprocess
import sys
import time
import urllib.request

SERVICE = 'gtron.service'
REPO = Path('/data/gtron/go-tron')
DATADIR = Path('/data/gtron/main/datadir')
RELEASES = Path('/var/lib/gtron-releases')
CURRENT = RELEASES / 'gtron.current'
SPACE_GUARD = '/usr/local/libexec/gtron-mainnet-space-guard.py'
HELPER = '/usr/local/libexec/gtron-mainnet-release.py'
LOCK = Path('/run/lock/gtron-mainnet-release.lock')
HEALTH = 'http://127.0.0.1:8090/wallet/getnodeinfo'
MAX_BINARY = 512 << 20
SYSTEMCTL_STOP_DEFAULT = 660
SYSTEMCTL_STOP_MARGIN = 60


def service_stop_timeout():
    """Honor the unit's configured TimeoutStopUSec (+ margin, at least 660s)."""
    try:
        raw = show('TimeoutStopUSec').get('TimeoutStopUSec', '').strip()
        if raw:
            return max(SYSTEMCTL_STOP_DEFAULT, int(systemd_duration_seconds(raw)) + SYSTEMCTL_STOP_MARGIN)
    except Exception:
        pass
    return SYSTEMCTL_STOP_DEFAULT


class SourceDifferent(Exception):
    pass


class SameSourceUnhealthy(Exception):
    pass


class StartupIdentityError(RuntimeError):
    """The single pinned startup process cannot become the accepted reader."""
    pass


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def command(argv, timeout=60):
    result = subprocess.run(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, timeout=timeout, check=False)
    require(result.returncode == 0,
            '%s failed (%d): %s' % (' '.join(argv), result.returncode,
                                    result.stderr.decode('utf-8', 'replace')[-2000:]))
    return result.stdout.decode('utf-8', 'replace')


def show(*names):
    lines = command(['/bin/systemctl', 'show', SERVICE, '--no-pager'] +
                    (['--property=' + name for name in names] if names else ['--all']), 30).splitlines()
    result = {}
    for line in lines:
        name, separator, value = line.partition('=')
        if separator:
            result.setdefault(name, []).append(value)
    return {name: '\n'.join(values) for name, values in result.items()}


def root_sha(path):
    fd = os.open(str(path), os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, 'rb') as stream:
        before = os.fstat(stream.fileno())
        require(stat.S_ISREG(before.st_mode) and before.st_uid == 0 and
                not before.st_mode & 0o022 and before.st_size <= MAX_BINARY,
                'unsafe root-owned binary: ' + str(path))
        digest, size = hashlib.sha256(), 0
        while True:
            chunk = stream.read(1 << 20)
            if not chunk:
                break
            size += len(chunk)
            require(size <= MAX_BINARY, 'binary exceeded hash limit')
            digest.update(chunk)
        after = os.fstat(stream.fileno())
    require(size == before.st_size and
            (before.st_dev, before.st_ino, before.st_mtime_ns, before.st_ctime_ns) ==
            (after.st_dev, after.st_ino, after.st_mtime_ns, after.st_ctime_ns),
            'binary changed during hash')
    return digest.hexdigest()


def atomic_root(path, data, mode):
    path = Path(path)
    temporary = path.with_name('.' + path.name + '.release-%d' % os.getpid())
    fd = os.open(str(temporary), os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, mode)
    try:
        with os.fdopen(fd, 'wb') as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.chown(str(temporary), 0, 0)
        os.chmod(str(temporary), mode)
        os.replace(str(temporary), str(path))
        directory = os.open(str(path.parent), os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if os.path.lexists(str(temporary)):
            os.unlink(str(temporary))


def systemd_exec(value):
    matches = re.findall(r'\{([^{}]+)\}', value)
    require(len(matches) == 1 and value.strip() == '{' + matches[0] + '}',
            'expected one effective ExecStart')
    fields = {}
    for field in re.split(r'\s*;\s*', matches[0]):
        field = field.strip()
        name, sep, text = field.partition('=')
        name, text = name.strip(), text.strip()
        require(sep and name not in fields, 'ambiguous ExecStart')
        fields[name] = text
    require(fields.get('ignore_errors') == 'no' and fields.get('path', '').startswith('/'),
            'unsafe effective ExecStart')
    argv = shlex.split(fields.get('argv[]', ''))
    require(argv and argv[0] == fields['path'], 'ExecStart path/argv mismatch')
    return fields['path'], argv


def proc_identity(pid):
    require(pid > 1, 'invalid MainPID')
    exe = os.readlink('/proc/%d/exe' % pid)
    with open('/proc/%d/cmdline' % pid, 'rb') as stream:
        raw = stream.read(1 << 20)
    require(len(raw) < 1 << 20, 'process arguments too large')
    argv = [part.decode('utf-8') for part in raw.split(b'\0') if part]
    return exe, argv


def proc_sha(pid):
    with open('/proc/%d/exe' % pid, 'rb') as stream:
        digest, size = hashlib.sha256(), 0
        while True:
            chunk = stream.read(1 << 20)
            if not chunk:
                break
            size += len(chunk)
            require(size <= MAX_BINARY, 'process binary too large')
            digest.update(chunk)
    return digest.hexdigest()


def wallet_head():
    with urllib.request.urlopen(HEALTH, timeout=5) as response:
        require(response.status == 200, 'Wallet API returned non-200')
        raw = response.read((1 << 20) + 1)
    require(len(raw) <= 1 << 20, 'Wallet node-info response is too large')
    value = json.loads(raw)
    number = value.get('currentBlock')
    require(isinstance(number, int) and not isinstance(number, bool) and number > 0,
            'Wallet API has no current block')
    return number


def systemd_duration_seconds(raw):
    """Parse the human-readable TimeoutStartUSec value from systemd 219."""
    raw = raw.strip()
    if re.fullmatch(r'[0-9]+', raw):
        return int(raw) / 1000000.0
    units = {'d': 86400, 'h': 3600, 'min': 60, 's': 1,
             'ms': 0.001, 'us': 0.000001}
    parts = list(re.finditer(r'([0-9]+)(min|ms|us|d|h|s)', raw))
    if not parts or re.sub(r'([0-9]+)(min|ms|us|d|h|s)', '', raw).strip():
        raise RuntimeError('unrecognized deploy TimeoutStartUSec: ' + raw)
    return sum(int(part.group(1)) * units[part.group(2)] for part in parts)


def proc_exe_fingerprint(pid):
    info = os.stat('/proc/%d/exe' % pid)
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)


def wait_healthy(binary, digest, expected_args, timeout=180):
    deadline = time.monotonic() + timeout
    started = time.monotonic()
    next_progress = started + 60
    last = 'service did not start'
    state = 'unknown'
    pinned_pid = None
    verified_sha = False
    pinned_exe = None
    while time.monotonic() < deadline:
        try:
            props = show('ActiveState', 'MainPID')
            state = props.get('ActiveState')
            if state in ('inactive', 'failed', 'deactivating'):
                raise StartupIdentityError('service exited during startup verification: ' + str(state))
            require(state == 'active', 'service not active yet: ' + str(state))
            pid = int(props.get('MainPID', '0'))
            if pinned_pid is not None and pid != pinned_pid:
                raise StartupIdentityError('service PID changed during startup verification: %d -> %d' %
                                           (pinned_pid, pid))
            require(pid > 0, 'service has no main PID')
            pinned_pid = pid
            exe, argv = proc_identity(pid)
            if exe != binary or argv != expected_args:
                raise StartupIdentityError('running process path/flags differ')
            fingerprint = proc_exe_fingerprint(pid)
            if pinned_exe is not None and fingerprint != pinned_exe:
                raise StartupIdentityError('running executable changed during startup verification')
            pinned_exe = fingerprint
            if not verified_sha:
                if proc_sha(pid) != digest:
                    raise StartupIdentityError('running executable SHA differs')
                verified_sha = True
            wallet_head()
            if proc_sha(pid) != digest or proc_exe_fingerprint(pid) != pinned_exe:
                raise StartupIdentityError('running executable changed before health acceptance')
            return pid
        except StartupIdentityError:
            raise
        except Exception as error:
            last = str(error)
            now = time.monotonic()
            if now >= next_progress:
                print('mainnet release: waiting for startup verification '
                      'elapsed=%ds pid=%s state=%s last=%s' %
                      (int(now - started), pinned_pid or '-', state, last),
                      file=sys.stderr, flush=True)
                next_progress = now + 60
            time.sleep(min(2, max(0, deadline - now)))
    raise RuntimeError('service health/identity timeout: ' + last)


def check_layout(datadir, argv):
    """Check the actual service layout, including dangling links and old fences."""
    datadir = Path(datadir)
    for path in (datadir / 'gtron' / 'history', datadir / 'gtron' / 'history-staging',
                 datadir.parent / 'DIRECT_HISTORY_MOVE_IN_PROGRESS',
                 datadir.parent / 'MIGRATION_IN_PROGRESS.json',
                 datadir.parent / 'HISTORY_SHARED_CHUNKS_REQUIRES_READER_V3.json',
                 datadir.parent / 'HISTORY_STAGING_STORAGE_HANDOFF.json',
                 datadir.parent / 'HISTORY_STAGING_PREPARED.json',
                 datadir.parent / 'HISTORY_STAGING_REPIN_INTENT.json',
                 datadir.parent / 'HISTORY_STAGING_ACTIVATION_INTENT.json',
                 *(base / name for base in (datadir.parent, datadir, datadir / 'gtron')
                   for name in ('DIRECT_HISTORY_REQUIRED.json', 'HISTORY_STAGING_READER_REQUIRED.json'))):
        try:
            path.lstat()
        except FileNotFoundError:
            continue
        raise RuntimeError('legacy history layout at %s. Use fresh genesis or snapshot bootstrap '
                           'in a clean datadir. Do not delete individual stores.' % path)
    seen = set()
    for i, arg in enumerate(argv):
        flag, sep, value = arg.partition('=')
        if flag not in ('--datadir', '--prune.mode', '--history.reference-container'):
            continue
        require(flag not in seen, 'duplicate ' + flag)
        seen.add(flag)
        if flag == '--history.reference-container':
            require(sep and value.lower() in ('false', '0'), 'retired ' + flag)
            continue
        if not sep:
            require(i + 1 < len(argv), 'missing value for ' + flag)
            value = argv[i + 1]
        if flag == '--datadir':
            require(value == str(datadir), 'unexpected datadir')
        else:
            require(value in ('archive', 'full', 'blocks', 'minimal'),
                    'unsupported --prune.mode ' + value + '. Use fresh genesis or snapshot bootstrap.')
    require('--datadir' in seen, 'explicit --datadir required')


def unit_config():
    props = show('ActiveState', 'MainPID', 'ExecStart', 'ExecStartPre', 'User', 'Group')
    require(props.get('User') == props.get('Group') == 'java-tron', 'unexpected service owner')
    binary, argv = systemd_exec(props.get('ExecStart', ''))
    require(binary == str(CURRENT), 'mainnet ExecStart must use ' + str(CURRENT))
    # systemd versions serialize the commands on one or several lines.
    pre = re.findall(r'\{[^{}]+\}', props.get('ExecStartPre', ''))
    guards = [systemd_exec(entry)[1] for entry in pre]
    require(guards == [['/usr/bin/python3', '-B', SPACE_GUARD, 'check'],
                       ['/usr/bin/python3', '-B', HELPER, 'check-service']],
            'expected the space and release startup guards, in order')
    check_layout(DATADIR, argv)
    return props, argv


def require_release_directory():
    info = RELEASES.lstat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == 0 and not info.st_mode & 0o022,
            'unsafe release directory')


def read_pin():
    require_release_directory()
    target = os.readlink(str(CURRENT))
    match = re.fullmatch(r'gtron\.([0-9a-f]{40})\.([0-9a-f]{64})', target)
    require(match and CURRENT.lstat().st_uid == 0, 'invalid mainnet release pin')
    source, digest = match.groups()
    binary = str(RELEASES / target)
    require(root_sha(binary) == digest, 'pinned release SHA differs')
    return binary, source, digest


def inspect():
    props, argv = unit_config()
    state = props['ActiveState']
    pid = int(props['MainPID'])
    active = state == 'active'
    require((active and pid > 1) or (state in ('inactive', 'failed') and pid == 0),
            'service is transitioning or has unexpected MainPID')
    if not os.path.lexists(CURRENT):
        require(not active, 'active service has no release pin')
        return None  # first install, no rollback target
    binary, source, digest = read_pin()
    if active:
        exe, process_args = proc_identity(pid)
        require(exe == binary and process_args == argv and proc_sha(pid) == digest,
                'running process differs from guarded service. Stop before planned flag changes.')
    return {'binary': binary, 'sha': digest, 'source': source, 'argv': argv,
            'active': active, 'active_state': state, 'main_pid': pid}


def candidate_bytes(path, claimed_sha):
    path = Path(path)
    require(re.fullmatch(r'[0-9a-f]{64}', claimed_sha or ''), 'invalid candidate SHA')
    require(re.fullmatch(re.escape(str(REPO / 'build')) + r'/deploy\.[^/]+/gtron', str(path)),
            'candidate outside deployment build directory')
    fd = os.open(str(path), os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, 'rb') as stream:
        before = os.fstat(stream.fileno())
        require(stat.S_ISREG(before.st_mode) and 0 < before.st_size <= MAX_BINARY,
                'candidate binary is missing or too large')
        data = stream.read(MAX_BINARY + 1)
        after = os.fstat(stream.fileno())
    require(len(data) == before.st_size and
            (before.st_dev, before.st_ino, before.st_mtime_ns, before.st_ctime_ns) ==
            (after.st_dev, after.st_ino, after.st_mtime_ns, after.st_ctime_ns) and
            hashlib.sha256(data).hexdigest() == claimed_sha,
            'candidate binary changed or SHA differs')
    return data


def install_release(source, digest, binary_data):
    try:
        RELEASES.mkdir(mode=0o755)
    except FileExistsError:
        pass
    else:
        RELEASES.chmod(0o755)  # preserve service access even under a strict root umask
    require_release_directory()
    binary = RELEASES / ('gtron.' + source + '.' + digest)
    if not os.path.lexists(binary):
        atomic_root(binary, binary_data, 0o755)
    require(root_sha(binary) == digest, 'installed release SHA differs')
    return str(binary)


def select_release(binary):
    require_release_directory()
    temp = CURRENT.with_name('.current-%d' % os.getpid())
    os.symlink(Path(binary).name, str(temp))
    try:
        os.replace(str(temp), str(CURRENT))
        directory = os.open(str(RELEASES), os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if os.path.lexists(temp):
            temp.unlink()


def verify(source):
    old = inspect()
    if old is None or old['source'] != source:
        raise SourceDifferent('mainnet needs release ' + source)
    if not old['active']:
        raise SameSourceUnhealthy('requested source is configured but service is inactive')
    try:
        wallet_head()
    except Exception as error:
        raise SameSourceUnhealthy('Wallet API unhealthy: ' + str(error))
    return {'source_commit': source, 'binary': old['binary'],
            'binary_sha256': old['sha'], 'verified': True}


def start_pinned(binary, source, digest, argv, timeout):
    check_layout(DATADIR, argv)
    select_release(binary)
    require(read_pin() == (binary, source, digest), 'release pin changed')
    require(unit_config()[1] == argv, 'effective service flags changed during deployment')
    command(['/bin/systemctl', 'start', SERVICE], 120)
    return wait_healthy(binary, digest, argv, timeout=timeout)


def restore(old, health_timeout=None):
    require(root_sha(old['binary']) == old['sha'], 'rollback binary changed')
    start_pinned(old['binary'], old['source'], old['sha'], old['argv'], health_timeout or 180)


def deploy(source, candidate, digest, health_timeout=None, fresh_state_no_rollback=False):
    require(re.fullmatch(r'[0-9a-f]{40}', source or ''), 'invalid source commit')
    head = command(['/usr/bin/git', '--git-dir=' + str(REPO / '.git'),
                    'rev-parse', 'HEAD'], 30).strip()
    require(head == source, 'checkout does not match requested source')
    old = inspect()
    if fresh_state_no_rollback and old:
        require(old['active_state'] in ('inactive', 'failed') and old['main_pid'] == 0,
                'fresh-state deployment requires mainnet already stopped')
    argv = old['argv'] if old else unit_config()[1]
    binary_data = candidate_bytes(candidate, digest)
    binary = install_release(source, digest, binary_data)
    # Inspect the immutable bytes we actually intend to start.
    buildinfo = command(['/data/go/bin/go', 'version', '-m', binary], 30)
    for token in ('\tvcs.revision=' + source, '\t-tags=sapling',
                  '\tCGO_ENABLED=1', '\tGOOS=linux', '\tGOARCH=amd64'):
        require(any(line.endswith(token) for line in buildinfo.splitlines()),
                'candidate build info differs: ' + token.strip())
    try:
        if old and old['active']:
            command(['/bin/systemctl', 'stop', SERVICE], service_stop_timeout())
        pid = start_pinned(binary, source, digest, argv, health_timeout or 180)
        return {'deployed': True, 'source_commit': source, 'binary': binary,
                'binary_sha256': digest, 'pid': pid}
    except Exception as error:
        try:
            command(['/bin/systemctl', 'stop', SERVICE], service_stop_timeout())
        except Exception as stop_error:
            raise RuntimeError('deployment failed: %s; stop failed: %s' % (error, stop_error))
        if not old or fresh_state_no_rollback:
            raise RuntimeError('fresh-state deployment failed: %s; service stopped; '
                               'new configuration retained; old binary was not restored' % error)
        try:
            restore(old, health_timeout=health_timeout)
        except Exception as rollback_error:
            raise RuntimeError('deployment failed: %s; rollback failed: %s' %
                               (error, rollback_error))
        raise


@contextmanager
def release_lock():
    fd = os.open(str(LOCK), os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(fd)
        require(stat.S_ISREG(info.st_mode) and info.st_uid == 0 and info.st_nlink == 1
                and stat.S_IMODE(info.st_mode) == 0o600, 'unsafe release lock')
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='action')
    sub.add_parser('check-service')
    sub.add_parser('check-deploy')
    unit = sub.add_parser('check-unit')
    unit.add_argument('name')
    unit.add_argument('binary')
    check = sub.add_parser('verify')
    check.add_argument('--source', required=True)
    publish = sub.add_parser('deploy')
    publish.add_argument('--source', required=True)
    publish.add_argument('--candidate', required=True)
    publish.add_argument('--sha256', required=True)
    publish.add_argument('--fresh-state-no-rollback', action='store_true')
    args = parser.parse_args()
    if args.action == 'check-unit':
        raw = command(['/bin/systemctl', 'show', args.name, '--property=ExecStart', '--no-pager'])
        binary, argv = systemd_exec(raw.partition('=')[2])
        require(binary == args.binary, 'ExecStart must use ' + args.binary)
        for i, arg in enumerate(argv):
            if arg == '--datadir' or arg.startswith('--datadir='):
                datadir = arg.partition('=')[2] if '=' in arg else argv[i + 1]
                require(os.path.isabs(datadir), 'absolute datadir required')
                check_layout(datadir, argv)
                return
        raise RuntimeError('explicit --datadir required')
    if args.action == 'check-service':
        unit_config()
        read_pin()
        return
    if args.action == 'check-deploy':
        unit_config()
        return
    require(args.action in ('verify', 'deploy'), 'release action required')
    require(os.geteuid() == 0, 'root required')
    with release_lock():
        if args.action == 'verify':
            result = verify(args.source)
        else:
            result = deploy(args.source, args.candidate, args.sha256,
                            fresh_state_no_rollback=args.fresh_state_no_rollback)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    try:
        main()
    except SourceDifferent as error:
        print('mainnet release: ' + str(error), file=sys.stderr)
        sys.exit(3)
    except SameSourceUnhealthy as error:
        print('mainnet release: ' + str(error), file=sys.stderr)
        sys.exit(4)
    except Exception as error:
        print('mainnet release: ' + str(error), file=sys.stderr)
        sys.exit(1)
