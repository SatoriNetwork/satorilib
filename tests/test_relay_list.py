"""getRelays asks central for the old list, or with a Nostr key for this neuron's own."""

import json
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


def test_inputs_are_reported_with_the_neurons_login():
    sent = []

    def call(function, endpoint, payload=None, raiseForStatus=True, **kwargs):
        sent.append((function.__name__, endpoint, payload, raiseForStatus))
        return SimpleNamespace(status_code=200, json=lambda: {"stored": {"btc": ["gold"], "eth": []}})

    client = SatoriServerClient.__new__(SatoriServerClient)
    client._makeAuthenticatedCall = call
    assert client.reportInputs({"btc": ["gold", "nothing"], "eth": []}) == {"btc": ["gold"], "eth": []}
    assert sent == [("post", "/api/v1/inputs/report", '{"btc": ["gold", "nothing"], "eth": []}', False)]


def test_a_newer_report_carries_the_check_and_the_profile():
    """With `more`, the report is the newer shape: each stream's inputs in use, its model's check and its
    correlation profile. A stream with a profile and no input in use is in it too."""
    sent = []

    def call(function, endpoint, payload=None, raiseForStatus=True, **kwargs):
        sent.append(json.loads(payload))
        return SimpleNamespace(status_code=200, json=lambda: {"stored": {"btc": ["gold"], "eth": []}})

    client = SatoriServerClient.__new__(SatoriServerClient)
    client._makeAuthenticatedCall = call
    entry = {"input": "oil", "score": 0.2, "strength": 0.4, "lead": 1, "sign": -1, "steady": 5, "tries": 920, "rows": 600}
    more = {"btc": {"error": 0.8, "profile": [entry]}, "eth": {"profile": [entry]}}
    assert client.reportInputs({"btc": ["gold"]}, more) == {"btc": ["gold"], "eth": []}
    assert sent == [{"v": 2, "streams": {
        "btc": {"used": ["gold"], "error": 0.8, "profile": [entry]},
        "eth": {"used": [], "profile": [entry]}}}]
    # With nothing more to say it is the report as it was.
    sent.clear()
    client.reportInputs({"btc": ["gold"]}, {})
    client.reportInputs({"btc": ["gold"]})
    assert sent == [{"btc": ["gold"]}, {"btc": ["gold"]}]


def test_an_older_central_gets_the_inputs_in_use_alone():
    """A central that knows the call and not the newer shape refuses it (422): it is told what it understands."""
    sent = []

    def call(function, endpoint, payload=None, raiseForStatus=True, **kwargs):
        sent.append(json.loads(payload))
        if "v" in sent[-1]:
            return SimpleNamespace(status_code=422, json=lambda: {"detail": "a report is an object of at most 60 streams"})
        return SimpleNamespace(status_code=200, json=lambda: {"stored": {"btc": ["gold"]}})

    client = SatoriServerClient.__new__(SatoriServerClient)
    client._makeAuthenticatedCall = call
    assert client.reportInputs({"btc": ["gold"]}, {"btc": {"error": 0.8, "profile": []}}) == {"btc": ["gold"]}
    assert [("v" in body) for body in sent] == [True, False] and sent[1] == {"btc": ["gold"]}
    # One that does not know the call at all (404) is asked once.
    sent.clear()
    client._makeAuthenticatedCall = lambda function, endpoint, payload=None, **kwargs: (
        sent.append(payload), SimpleNamespace(status_code=404, json=lambda: {}))[1]
    assert client.reportInputs({"btc": ["gold"]}, {"btc": {"error": 0.8}}) is None and len(sent) == 1


def test_a_report_central_did_not_take_is_none():
    client = SatoriServerClient.__new__(SatoriServerClient)
    for answer in (SimpleNamespace(status_code=404, json=lambda: {"detail": "Not Found"}),      # an older central
                   SimpleNamespace(status_code=422, json=lambda: {"detail": "no"}),
                   SimpleNamespace(status_code=200, json=lambda: ["not", "an", "answer"]),
                   SimpleNamespace(status_code=200, json=lambda: {"stored": None})):
        client._makeAuthenticatedCall = lambda function, endpoint, answer=answer, **kwargs: answer
        assert client.reportInputs({"btc": ["gold"]}) is None

    def down(function, endpoint, **kwargs):
        raise ConnectionError("central down")
    client._makeAuthenticatedCall = down
    assert client.reportInputs({"btc": ["gold"]}) is None
