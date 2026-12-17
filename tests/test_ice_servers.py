"""getIceServers: the ICE servers a direct link opens with (central's GET /api/v1/peer/ice, a logged-in neuron's own call)."""

from types import SimpleNamespace

import pytest

from satorilib.server.server import SatoriServerClient

ANSWER = {'ice_servers': [{'urls': ['stun:stun.example:19302']},
                          {'urls': ['turn:turn.example:3478?transport=udp', 'turn:turn.example:3478?transport=tcp'],
                           'username': '1800000000:alias', 'credential': 'secret'}],
          'ttl': 86400}


def _client(answer=ANSWER, error=None):
    asked = []
    client = SatoriServerClient.__new__(SatoriServerClient)

    def call(function, endpoint, **kwargs):
        asked.append((function, endpoint, kwargs))
        if error:
            raise error
        return SimpleNamespace(json=lambda: answer)
    client._makeAuthenticatedCall = call
    return client, asked


def test_it_is_an_authenticated_get_of_the_ice_endpoint_and_returns_the_servers_and_their_ttl():
    import requests
    client, asked = _client()
    assert client.getIceServers() == ANSWER
    assert asked == [(requests.get, '/api/v1/peer/ice', {})]  # no payload: the call is the neuron's own, its login says who


def test_a_failure_is_raised_for_the_caller_to_keep_the_last_list_while_it_holds():
    client, _ = _client(error=ConnectionError('central is down'))
    with pytest.raises(ConnectionError):
        client.getIceServers()


def test_the_turn_credential_is_in_no_log_line_of_the_call(monkeypatch):
    """Through the real _makeAuthenticatedCall: it logs the first 40 characters of an answer, and the credential is past them."""
    import json
    import requests
    from satorilib.server import server
    lines = []
    for level in ('info', 'warning', 'error', 'debug'):
        monkeypatch.setattr(server.logging, level, lambda *a, **k: lines.append(' '.join(str(x) for x in a)), raising=False)
    client = SatoriServerClient.__new__(SatoriServerClient)
    client.url = 'https://central.example'
    client._access_token = 'jwt'
    client._ensure_authenticated = lambda: None
    body = json.dumps(ANSWER)
    monkeypatch.setattr(requests, 'get', lambda url, headers=None, data=None, timeout=None: SimpleNamespace(
        ok=True, status_code=200, text=body, json=lambda: ANSWER))
    assert client.getIceServers() == ANSWER
    assert any('/api/v1/peer/ice' in line for line in lines)  # the call is logged
    assert not any('secret' in line or '1800000000:alias' in line for line in lines)
