"""The register's proof of the Nostr key (satorilib.server.nostr_proof): a NIP-98 event by that key.

VECTOR_* are also the site's (satori src/nostr/nip98.test.js): the same inputs give the same body and event id
(the id worked out from NIP-01 by hand; a BIP-340 signature is not the same twice, so it is not pinned).
"""
import base64
import hashlib
import json
import time

from nostr_sdk import Event

from satorilib.server.nostr_proof import nostrProof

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
