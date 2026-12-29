'''The Nostr key's proof on a register: a NIP-98 event (kind 27235) signed by the key the register names.'''
import base64
import hashlib
import json

from nostr_sdk import EventBuilder, Keys, Kind, Tag, Timestamp

NIP98_KIND = 27235


def nostrProof(
    secretHex: str,
    url: str,
    aliasPubkey: str,
    challenge: str,
    now: int = None,
) -> tuple[bytes, str]:
    '''(body, Authorization header) that proves a register's Nostr key: the
    register is POSTed to `url` with them, the body exactly as given here.

    The body is JSON naming the alias and the register's challenge. The header
    is `Nostr <base64 of the event JSON>`, the event signed by `secretHex`,
    dated `now` (unix seconds; this clock's when not given), its tags `u` (the
    url), `method` POST and `payload` (the body's sha256). The site makes the
    same (satori src/nostr/nip98.js).
    '''
    body = json.dumps(
        {'alias-pubkey': aliasPubkey, 'challenge': challenge},
        separators=(',', ':')).encode()
    builder = EventBuilder(Kind(NIP98_KIND), '').tags([
        Tag.parse(['u', url]),
        Tag.parse(['method', 'POST']),
        Tag.parse(['payload', hashlib.sha256(body).hexdigest()])])
    if now is not None:
        builder = builder.custom_created_at(Timestamp.from_secs(int(now)))
    event = builder.finalize(Keys.parse(secretHex))
    return body, 'Nostr ' + base64.b64encode(event.as_json().encode()).decode()
