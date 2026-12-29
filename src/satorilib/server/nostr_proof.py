'''NIP-98: a request signed by a Nostr key, and with it that key's proof on a register.

The one builder of these events here and in the neuron (satorineuron/ingest.py).'''
import base64
import hashlib
import json
import re
from urllib.parse import urlsplit

from nostr_sdk import EventBuilder, Keys, Kind, Tag, Timestamp

NIP98_KIND = 27235


def signedPost(secretHex: str, url: str, data: dict, now: int = None) -> tuple[bytes, str]:
    '''(body, Authorization header) of a POST of `data` as JSON to `url` signed
    by `secretHex`: the POST is made with the body exactly as given here.

    The header is `Nostr <base64 of the event JSON>`, the event dated `now`
    (unix seconds; this clock's when not given), its tags `u` (the url),
    `method` POST and `payload` (the body's sha256). The site makes the same
    (satori src/nostr/nip98.js).
    '''
    body = json.dumps(data, separators=(',', ':')).encode()
    builder = EventBuilder(Kind(NIP98_KIND), '').tags([
        Tag.parse(['u', url]),
        Tag.parse(['method', 'POST']),
        Tag.parse(['payload', hashlib.sha256(body).hexdigest()])])
    if now is not None:
        builder = builder.custom_created_at(Timestamp.from_secs(int(now)))
    event = builder.finalize(Keys.parse(secretHex))
    return body, 'Nostr ' + base64.b64encode(event.as_json().encode()).decode()


def nostrProof(
    secretHex: str,
    url: str,
    aliasPubkey: str,
    challenge: str,
    now: int = None,
) -> tuple[bytes, str]:
    '''(body, Authorization header) that proves a register's Nostr key: the
    register is POSTed to `url` with them. The body names the alias and the
    register's challenge; `secretHex` is the key in the register's
    `nostr-pubkey`.

    Central takes a proof that names its public url to the letter, so the url
    is signed with its host in small letters and without a default port,
    however Central's address was typed.
    '''
    at = urlsplit(url)
    host = re.sub({'https': ':443$', 'http': ':80$'}.get(
        at.scheme, '$'), '', at.netloc.lower())
    return signedPost(
        secretHex, at._replace(netloc=host).geturl(),
        {'alias-pubkey': aliasPubkey, 'challenge': challenge}, now)
