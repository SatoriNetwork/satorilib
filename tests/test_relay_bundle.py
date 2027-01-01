"""The relay bundle's write policy (src/satorilib/relay, a copy of SatoriNetwork/satori-relay), run as strfry runs it
in the bundle: the conf and the policy in one folder, strfry in another that holds its store."""

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

import satorilib
from satorilib.satori_nostr import models

BUNDLE = Path(satorilib.__file__).parent / 'relay'
CAP = int(re.search(r'mapsize = (\d+)', (BUNDLE / 'strfry.conf').read_text()).group(1))


@pytest.fixture
def ask(tmp_path):
    """Asks a policy in the bundle's folder (its own, unless another is named) about an event of `kind` that came by
    `source`, with the store `size` bytes long (none of them on the disk)."""
    etc, app = tmp_path / 'etc', tmp_path / 'app'
    etc.mkdir()
    (app / 'strfry-db').mkdir(parents=True)
    for name in ('strfry.conf', 'write-policy.py'):
        shutil.copy(BUNDLE / name, etc / name)
    assert re.findall(r'plugin = "/etc/(.*)"', (etc / 'strfry.conf').read_text()) == ['write-policy.py']

    def ask(kind, size=0, source='IP4', policy='write-policy.py'):
        with open(app / 'strfry-db' / 'data.mdb', 'wb') as store:
            store.truncate(size)
        request = {'type': 'new', 'event': {'id': 'e', 'pubkey': '0' * 64, 'kind': kind, 'tags': []}, 'sourceType': source}
        ran = subprocess.run([etc / policy], cwd=app, input=json.dumps(request) + '\n',
                             capture_output=True, text=True, timeout=30)
        assert ran.returncode == 0, ran.stderr
        return json.loads(ran.stdout)
    return ask


def test_the_relay_takes_every_kind_satorilib_names(ask):
    """A kind added here and not to the policy would be refused by every public relay."""
    kinds = {value for name, value in vars(models).items() if name.startswith('KIND_')}
    assert len(kinds) >= 7
    for kind in kinds:
        assert ask(kind) == {'id': 'e', 'action': 'accept'}, kind


def test_the_relay_refuses_another_kind_and_says_why(ask):
    assert ask(1) == {'id': 'e', 'action': 'reject',
                      'msg': 'blocked: this relay stores only Satori Network events, not kind 1'}


def test_a_full_relay_refuses_every_event_and_says_why(ask):
    """Full is the store's file at 15/16 of its cap, strfry's mapsize: at the cap's last page strfry itself stops."""
    assert ask(models.KIND_DATASTREAM_DATA, CAP // 16 * 15 - 1) == {'id': 'e', 'action': 'accept'}
    assert ask(models.KIND_DATASTREAM_DATA, CAP // 16 * 15) == {
        'id': 'e', 'action': 'reject', 'msg': "error: this relay's store is full"}
    assert ask(models.KIND_DATASTREAM_DATA, CAP)['action'] == 'reject'


def test_a_policy_with_a_rule_of_its_own_runs_the_bundles_and_a_full_store_refuses_for_it_too(ask, tmp_path):
    """A Satori node's private relay takes events by its own rule, not by their kind: its policy is a file beside the
    bundle's that runs the bundle's with that rule."""
    own = tmp_path / 'etc' / 'own-policy.py'
    own.write_text("""#!/usr/bin/env python3
import importlib.util
import os
spec = importlib.util.spec_from_file_location('bundle', os.path.join(os.path.dirname(os.path.abspath(__file__)), 'write-policy.py'))
bundle = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bundle)
bundle.main(lambda request: None if request['sourceType'] == 'Sync' else 'blocked: not synced in')
""")
    own.chmod(0o755)
    assert ask(1, source='Sync', policy=own.name) == {'id': 'e', 'action': 'accept'}
    assert ask(models.KIND_DATASTREAM_DATA, policy=own.name) == {
        'id': 'e', 'action': 'reject', 'msg': 'blocked: not synced in'}
    assert ask(1, CAP // 16 * 15, source='Sync', policy=own.name) == {
        'id': 'e', 'action': 'reject', 'msg': "error: this relay's store is full"}
    assert ask(models.KIND_DATASTREAM_DATA, CAP // 16 * 15, policy=own.name)['msg'] == 'blocked: not synced in'
