"""The register's proof of the Nostr key (satorilib.server.nostr_proof): a NIP-98 event by that key.

VECTOR_* are also the site's (satori src/nostr/nip98.test.js): the same inputs give the same body and event id
(the id worked out from NIP-01 by hand; a BIP-340 signature is not the same twice, so it is not pinned).
"""
import base64
import hashlib
import json
import logging
import time
from unittest.mock import MagicMock, patch

import pytest
from nostr_sdk import Event

from satorilib.server.nostr_proof import nostrProof, signedPost
from satorilib.server.server import SatoriServerClient, registerProof
from satorilib.wallet.evrmore.identity import EvrmoreIdentity
from satorilib.wallet.evrmore.wallet import EvrmoreWallet
from satorilib.wallet.link import ALIAS_REPORT

SECRET = hashlib.sha256(b'satori register proof test vector').hexdigest()
PUBKEY = 'aedd37532d71b96eaa09e81fe611d58d480f363aa467f8dd4a24626c4060fdf1'
URL = 'https://network.satorinet.io/api/v1/peer/register'
ALIAS = '03a3a5a386e0b6af81e54dac571961f68a6d37183f41f39a297feea28ae8add34a'
CHALLENGE = 'register-proof-test-challenge'
VECTOR_TIME = 1798500000
VECTOR_BODY = f'{{"alias-pubkey":"{ALIAS}","challenge":"{CHALLENGE}"}}'.encode()
VECTOR_ID = '6689dbdb396989879f20cded69a31cdd3f13f9453b7f1ed9de6397b172d19528'


def _event(header: str) -> Event:
    scheme, _, payload = header.partition(' ')
    assert scheme == 'Nostr'
    return Event.from_json(base64.b64decode(payload, validate=True).decode())


def test_a_nip98_event_by_the_nostr_key():
    body, header = nostrProof(SECRET, URL, ALIAS, CHALLENGE, now=VECTOR_TIME)
    event = _event(header)
    assert event.verify()
    assert event.author().to_hex() == PUBKEY
    assert (event.kind().as_u16(), event.content(), event.created_at().as_secs()) == (27235, '', VECTOR_TIME)
    assert [tag.to_vec() for tag in event.tags()] == [
        ['u', URL], ['method', 'POST'], ['payload', hashlib.sha256(body).hexdigest()]]
    assert json.loads(body) == {'alias-pubkey': ALIAS, 'challenge': CHALLENGE}


def test_the_vector_the_site_also_gives():
    body, header = nostrProof(SECRET, URL, ALIAS, CHALLENGE, now=VECTOR_TIME)
    assert body == VECTOR_BODY
    assert _event(header).id().to_hex() == VECTOR_ID


def test_dated_now_when_no_time_is_given():
    before = int(time.time())
    _, header = nostrProof(SECRET, URL, ALIAS, CHALLENGE)
    assert before <= _event(header).created_at().as_secs() <= int(time.time())


def test_a_signed_post_of_any_data():
    body, header = signedPost(SECRET, 'https://ingest.test/directory', {'counter': 7}, now=VECTOR_TIME)
    event = _event(header)
    assert body == b'{"counter":7}'
    assert event.verify() and event.author().to_hex() == PUBKEY
    assert (event.kind().as_u16(), event.created_at().as_secs()) == (27235, VECTOR_TIME)
    assert [tag.to_vec() for tag in event.tags()] == [
        ['u', 'https://ingest.test/directory'], ['method', 'POST'], ['payload', hashlib.sha256(body).hexdigest()]]


# register ###############################################################

CENTRAL = 'http://central.test'
REGISTER = CENTRAL + '/api/v1/peer/register'


def _client(tmp_path, url=CENTRAL) -> SatoriServerClient:
    identity = EvrmoreIdentity(walletPath=str(tmp_path / 'alias.yaml'))
    return SatoriServerClient(alias=EvrmoreWallet(identity=identity, skipSave=True), url=url)


def _register(client, call='register', **kwargs):
    '''The one request a register (or checkin) posts to a central that takes it: (url, its keyword arguments).'''
    response = MagicMock(status_code=200, ok=True, text='{}')
    response.json.return_value = {}
    with patch('satorilib.server.server.requests.post', return_value=response) as post, \
            patch.object(client, '_getChallenge', return_value=CHALLENGE):
        getattr(client, call)(**kwargs)
    assert post.call_count == 1
    (url,), sent = post.call_args
    return url, sent


def _unproven(client, nostrPubkey=PUBKEY):
    '''What a register posts with no proof of the Nostr key, as it did before there was one.'''
    headers = {'alias-pubkey': client.alias.pubkey, **ALIAS_REPORT}
    if nostrPubkey:
        headers['nostr-pubkey'] = nostrPubkey
    headers.update({'message': CHALLENGE, 'signature': client.alias.ethSign(CHALLENGE)})
    return {'headers': headers, 'timeout': 10}


@pytest.fixture
def said(caplog, capfd):
    '''Everything logged and printed since the test began.'''
    caplog.set_level(logging.DEBUG)

    def all_of_it():
        out, err = capfd.readouterr()
        return caplog.text + out + err
    return all_of_it


@pytest.mark.parametrize('call', ['register', 'checkin'])
def test_handed_the_secret_it_proves_the_nostr_key(tmp_path, said, call):
    client = _client(tmp_path)
    url, sent = _register(client, call, nostrPubkey=PUBKEY, nostrSecret=SECRET)
    headers, body, before = sent['headers'], sent['data'], _unproven(client)['headers']
    assert url == REGISTER
    assert {name: headers[name] for name in before} == before    # the alias's proof and the rest, as before
    assert set(headers) - set(before) == {'Authorization', 'Content-Type'}
    event = _event(headers['Authorization'])
    assert event.verify() and event.author().to_hex() == headers['nostr-pubkey']
    assert [tag.to_vec() for tag in event.tags()] == [
        ['u', REGISTER], ['method', 'POST'], ['payload', hashlib.sha256(body).hexdigest()]]
    assert json.loads(body) == {'alias-pubkey': client.alias.pubkey, 'challenge': headers['message']}
    assert len(body) <= 1024
    assert SECRET not in repr(sent) + said()


def test_the_proof_names_central_by_its_public_url(tmp_path, monkeypatch):
    for name in ('SATORI_CENTRAL_URL', 'SATORI_API_URL', 'SATORI_ENV'):
        monkeypatch.delenv(name, raising=False)
    url, sent = _register(_client(tmp_path, url=None), nostrPubkey=PUBKEY, nostrSecret=SECRET)
    assert url == URL
    assert ['u', URL] in [tag.to_vec() for tag in _event(sent['headers']['Authorization']).tags()]


@pytest.mark.parametrize('call', ['register', 'checkin'])
@pytest.mark.parametrize(
    'nostrPubkey,nostrSecret', [(PUBKEY, None), (PUBKEY, ''), (None, SECRET)],
    ids=['no secret', 'empty secret', 'no key named'])
def test_with_no_secret_or_no_key_named_it_registers_unproven(tmp_path, call, nostrPubkey, nostrSecret):
    client = _client(tmp_path)
    _, sent = _register(client, call, nostrPubkey=nostrPubkey, nostrSecret=nostrSecret)
    assert sent == _unproven(client, nostrPubkey)


@pytest.mark.parametrize('call', ['register', 'checkin'])
@pytest.mark.parametrize('broken', ['not a key', 'signing fails'])
def test_a_proof_that_cannot_be_made_costs_no_register_and_tells_no_secret(tmp_path, said, call, broken):
    client = _client(tmp_path)
    secret = 'zz' * 32 if broken == 'not a key' else SECRET

    def fail(*args, **kwargs):
        raise ValueError(f'cannot sign with {secret}')    # an error that quotes the secret

    with patch('satorilib.server.nostr_proof.nostrProof', fail if broken == 'signing fails' else nostrProof):
        _, sent = _register(client, call, nostrPubkey=PUBKEY, nostrSecret=secret)
    assert sent == _unproven(client)
    heard = said()
    assert "Nostr key's proof was not made" in heard
    assert secret not in heard


@pytest.mark.parametrize('typed,named', [
    ('HTTPS://Central.TEST', 'https://central.test'),
    ('https://central.test:443', 'https://central.test'),
    ('http://Central.TEST:80', 'http://central.test'),
    ('https://Central.TEST:8443', 'https://central.test:8443')])
def test_however_its_address_was_typed_the_proof_names_the_url_central_expects(tmp_path, typed, named):
    '''Central takes a proof whose `u` is its public URL and the path, to the letter. nostrProof names it so for
    every caller, and only that changes: the request goes to the address as typed.'''
    _, header = nostrProof(SECRET, typed + '/api/v1/peer/register', ALIAS, CHALLENGE)
    url, sent = _register(_client(tmp_path, url=typed), nostrPubkey=PUBKEY, nostrSecret=SECRET)
    assert url == typed + '/api/v1/peer/register'
    for authorization in (header, sent['headers']['Authorization']):
        assert ['u', named + '/api/v1/peer/register'] in [tag.to_vec() for tag in _event(authorization).tags()]


# registerProof: what the neuron's web register, which posts for itself, adds too ##


def test_register_proof_is_the_header_and_body_a_register_adds():
    added, post = registerProof(PUBKEY, SECRET, URL, ALIAS, CHALLENGE)
    assert set(added) == {'Authorization', 'Content-Type'} and added['Content-Type'] == 'application/json'
    assert post == {'data': VECTOR_BODY}
    assert _event(added['Authorization']).author().to_hex() == PUBKEY


@pytest.mark.parametrize('nostrPubkey,nostrSecret,challenge', [
    (PUBKEY, None, CHALLENGE), (PUBKEY, '', CHALLENGE), (None, SECRET, CHALLENGE), (PUBKEY, SECRET, None),
    (PUBKEY, 'zz' * 32, CHALLENGE)],
    ids=['no secret', 'empty secret', 'no key named', 'no challenge', 'not a key'])
def test_register_proof_adds_nothing_when_there_can_be_no_proof(said, nostrPubkey, nostrSecret, challenge):
    assert registerProof(nostrPubkey, nostrSecret, URL, ALIAS, challenge) == ({}, {})
    assert 'zz' * 32 not in said()
