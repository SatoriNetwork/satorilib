"""Every yaml file satorilib.config writes, config.yaml and the key files
included, is replaced whole: a stop or a death midway leaves the old file or
none. Adds and removes wait for one another (the neuron's web UI, its threads
and its CLI all write config.yaml)."""
import os
import signal
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

from satorilib import config
from satorilib.config import config as files
from satorilib.wallet.evrmore.identity import EvrmoreIdentity

SETTINGS = {'neuron lock hash': 'x', 'relay mode': 'public'}


@pytest.fixture
def path(tmp_path):
    p = tmp_path / 'config.yaml'
    p.write_text(yaml.dump(SETTINGS))
    return str(p)


def _read(path):
    with open(path) as f:
        return yaml.safe_load(f)


def _slow_dump():
    """yaml.dump that takes a while, so that writes overlap for certain."""
    dump = yaml.dump

    def slow(*args, **kwargs):
        time.sleep(0.05)
        return dump(*args, **kwargs)
    return patch.object(files.yaml, 'dump', slow)


def _together(*calls):
    threads = [threading.Thread(target=call) for call in calls]
    for thread in threads:
        thread.start()
        time.sleep(0.01)
    for thread in threads:
        thread.join(30)


def test_adds_at_once_keep_every_key(path):
    with _slow_dump():
        _together(*[lambda i=i: config.add(data={f'key {i}': i}, path=path) for i in range(6)])
    assert _read(path) == {**SETTINGS, **{f'key {i}': i for i in range(6)}}


def test_a_remove_and_an_add_at_once_both_hold(path):
    with _slow_dump():
        _together(lambda: config.remove('relay mode', path=path),
                  lambda: config.add(data={'uiport': 1}, path=path))
    assert _read(path) == {'neuron lock hash': 'x', 'uiport': 1}


def test_processes_that_add_at_once_keep_every_key(path):
    code = ('import sys, time\n'
            'from satorilib import config\n'
            'for i in range(40):\n'
            '    config.add(data={sys.argv[2] + str(i): i}, path=sys.argv[1])\n')
    env = {**os.environ, 'PYTHONPATH': os.pathsep.join(p for p in sys.path if p)}
    running = [subprocess.Popen([sys.executable, '-c', code, path, who], env=env) for who in 'abc']
    assert [p.wait(90) for p in running] == [0, 0, 0]
    assert len(_read(path)) == len(SETTINGS) + 120


@pytest.mark.parametrize('call', [
    lambda path: config.add(data={'uiport': 1}, path=path),
    lambda path: config.put(data={'uiport': 1}, path=path),
    lambda path: config.remove('relay mode', path=path),
])
def test_a_write_that_stops_midway_leaves_the_old_file(path, call):
    def stops(data, f, **kwargs):
        f.write('neuron lo')
        raise OSError('disk full')
    with patch.object(files.yaml, 'dump', stops), pytest.raises(OSError):
        call(path)
    assert _read(path) == SETTINGS
    assert not list(Path(path).parent.glob('*.tmp'))


def test_lines_that_stop_midway_leave_the_old_file(path):
    def lines():
        yield 'neuron lo'
        raise OSError('disk full')
    with pytest.raises(OSError):
        config.write(lines=lines(), path=path)
    assert _read(path) == SETTINGS


def test_the_mode_and_owner_of_the_file_stay(path):
    os.chmod(path, 0o640)
    before = os.stat(path)
    with patch.object(files.os, 'fchown', wraps=os.fchown) as chown:
        config.add(data={'uiport': 1}, path=path)
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o640
    assert chown.call_args.args[1:] == (before.st_uid, before.st_gid)


def test_an_owner_that_cannot_be_given_back_is_no_error(path):
    with patch.object(files.os, 'fchown', side_effect=PermissionError):
        config.add(data={'uiport': 1}, path=path)
    assert _read(path)['uiport'] == 1


def test_a_link_stays_a_link(path, tmp_path):
    link = tmp_path / 'linked.yaml'
    link.symlink_to(path)
    config.add(data={'uiport': 1}, path=str(link))
    assert link.is_symlink()
    assert _read(path) == {**SETTINGS, 'uiport': 1}


def test_a_new_file_has_the_mode_of_any_new_file(tmp_path):
    (tmp_path / 'plain').write_text('')
    new = str(tmp_path / 'new.yaml')
    assert config.add(data={'uiport': 1}, path=new) == new
    assert os.stat(new).st_mode == os.stat(tmp_path / 'plain').st_mode


def test_remove_says_what_it_took_out(path):
    assert config.remove('relay mode', 'not there', path=path) == {'relay mode': 'public'}
    assert _read(path) == {'neuron lock hash': 'x'}


def _dies_mid_write(code: str, *args: str):
    """Run `code` in a new process that the kernel kills at the first byte past
    the eighth of any file it writes: a death midway, whatever does the writing."""
    head = ('import resource, signal, sys\n'
            'from satorilib import config\n'
            'from satorilib.wallet.evrmore.identity import EvrmoreIdentity\n'
            'signal.signal(signal.SIGXFSZ, signal.SIG_DFL)\n'
            'resource.setrlimit(resource.RLIMIT_FSIZE, (8, 8))\n')
    env = {**os.environ, 'PYTHONDONTWRITEBYTECODE': '1',
           'PYTHONPATH': os.pathsep.join(p for p in sys.path if p)}
    died = subprocess.run([sys.executable, '-c', head + code, *args], env=env, timeout=90)
    assert died.returncode == -signal.SIGXFSZ


@pytest.mark.parametrize('code', [
    "config.put(data={'uiport': 1}, path=sys.argv[1])",
    "config.add(data={'uiport': 1}, path=sys.argv[1])",
    "config.remove('relay mode', path=sys.argv[1])",
    "config.write(lines=['uiport: 1111111\\n'], path=sys.argv[1])",
])
def test_a_death_midway_leaves_the_old_file(path, code):
    _dies_mid_write(code, path)
    assert _read(path) == SETTINGS


def test_a_key_file_is_whole_or_not_there(tmp_path):
    key = tmp_path / 'alias.yaml'
    _dies_mid_write('EvrmoreIdentity(sys.argv[1])', str(key))
    assert not key.exists()
    # the next start makes one, and reads it
    assert EvrmoreIdentity(str(key)).address == EvrmoreIdentity(str(key)).address


def test_bytes_are_replaced_whole_too(tmp_path):
    kept = tmp_path / 'kept'
    with config.replacing(str(kept), 'wb') as f:
        f.write(b'\x00\xff')
    assert kept.read_bytes() == b'\x00\xff'
