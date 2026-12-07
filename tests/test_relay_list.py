"""getRelays asks central for the old list, or with a Nostr key for this neuron's own."""

from types import SimpleNamespace

from satorilib.server.server import SatoriServerClient


def _client(answer):
    asked = []
    client = SatoriServerClient.__new__(SatoriServerClient)

    def call(function, endpoint, **kwargs):
        asked.append(endpoint)
        return SimpleNamespace(json=lambda: answer)

    client._makeAuthenticatedCall = call
    return client, asked


def test_without_a_key_it_asks_for_the_list_every_neuron_gets():
    client, asked = _client([{"relay_url": "wss://a.example"}])
    assert client.getRelays() == [{"relay_url": "wss://a.example"}]
    assert asked == ["/api/v1/peer/relays"]


def test_with_its_nostr_key_it_asks_for_its_own_list():
    client, asked = _client([])
    assert client.getRelays(forPubkey="ab" * 32) == []
    assert asked == ["/api/v1/peer/relays?for=" + "ab" * 32]


def test_observation_history_is_the_streams_and_empty_when_it_fails(monkeypatch):
    from satorilib.server import server
    rows, asked = [{'observed_at': '1796054401.0', 'value': '19.0'}], []
    answers = iter([SimpleNamespace(ok=True, json=lambda: rows),
                    SimpleNamespace(ok=False, status_code=404),
                    SimpleNamespace(ok=True, json=lambda: {'detail': 'not a list'})])

    def get(url, params=None, timeout=None):
        asked.append((url, params))
        return next(answers)            # the fourth call raises
    monkeypatch.setattr(server.requests, 'get', get)
    client = SatoriServerClient.__new__(SatoriServerClient)
    client.url = 'https://central.example'
    assert client.getObservationsHistory('uuid-1') == rows
    assert asked == [('https://central.example/api/v1/observations/history',
                      {'stream_uuid': 'uuid-1', 'limit': 1000})]
    assert [client.getObservationsHistory('uuid-1') for _ in range(3)] == [[], [], []]


def test_relay_config_is_asked_with_the_neurons_key(monkeypatch):
    from satorilib.server import server
    asked = []

    def get(url, params=None, timeout=None):
        asked.append((url, params))
        return SimpleNamespace(ok=True, json=lambda: {'keep': 2, 'streams': [{'name': 'bitcoin', 'cadence_seconds': 3600}]})
    monkeypatch.setattr(server.requests, 'get', get)
    client = SatoriServerClient.__new__(SatoriServerClient)
    client.url = 'https://central.example'
    assert client.getRelayConfig(forPubkey='ab' * 32)['streams'][0]['name'] == 'bitcoin'
    assert client.getRelayConfig() == client.getRelayConfig(forPubkey=None)
    assert asked == [('https://central.example/api/v1/peer/relay-config', {'for': 'ab' * 32}),
                     ('https://central.example/api/v1/peer/relay-config', None),
                     ('https://central.example/api/v1/peer/relay-config', None)]


def test_observation_history_asks_for_what_is_after_or_before_a_time(monkeypatch):
    from satorilib.server import server
    asked = []

    def get(url, params=None, timeout=None):
        asked.append(params)
        return SimpleNamespace(ok=True, json=lambda: [])
    monkeypatch.setattr(server.requests, 'get', get)
    client = SatoriServerClient.__new__(SatoriServerClient)
    client.url = 'https://central.example'
    client.getObservationsHistory('uuid-1', before=1796054401.0)
    client.getObservationsHistory('uuid-1', limit=50, since=1796050000.0)
    assert asked == [{'stream_uuid': 'uuid-1', 'limit': 1000, 'before': 1796054401.0},
                     {'stream_uuid': 'uuid-1', 'limit': 50, 'since': 1796050000.0}]


def test_a_failed_history_call_is_told_from_a_stream_with_nothing(monkeypatch):
    from satorilib.server import server
    answers = iter([SimpleNamespace(ok=True, json=lambda: []), SimpleNamespace(ok=False, status_code=500)])
    monkeypatch.setattr(server.requests, 'get', lambda url, params=None, timeout=None: next(answers))
    client = SatoriServerClient.__new__(SatoriServerClient)
    client.url = 'https://central.example'
    assert client.observationsHistory('uuid-1') == []
    assert client.observationsHistory('uuid-1') is None
    assert client.observationsHistory('uuid-1') is None        # the third call raises
