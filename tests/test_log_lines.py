"""A stranger's text stays on the line of what the client prints or logs about
it."""
import asyncio
import json
import logging

import pytest
import pytest_asyncio
from nostr_sdk import Event, EventBuilder, Keys, Kind, Tag

from satorilib.satori_nostr import DiscoveryCut, SatoriNostr, SatoriNostrConfig
from satorilib.satori_nostr import client as client_module
from satorilib.satori_nostr.encryption import EncryptionError, encrypt_json
from satorilib.satori_nostr.models import (
    KIND_DATASTREAM_ANNOUNCE,
    KIND_DATASTREAM_DATA,
    KIND_PAYMENT,
    KIND_SUBSCRIPTION_ANNOUNCE,
)
from tests.mini_relay import MiniRelay

TEXT = "first\nSECOND"
UNKNOWN_KEY = json.dumps({TEXT: 1})


@pytest_asyncio.fixture
async def relay():
    relay = MiniRelay(max_limit=500)
    await relay.start()
    yield relay
    await relay.stop()


def client_of(*urls: str) -> SatoriNostr:
    return SatoriNostr(SatoriNostrConfig(
        keys=Keys.generate().secret_key().to_hex(), relay_urls=list(urls),
        follow_public=False))


def signed(keys: Keys, kind: int, content: str, tags: list = ()) -> Event:
    return (EventBuilder(Kind(kind), content)
            .tags([Tag.parse(t) for t in tags])
            .finalize(keys))


def one_line(text: str) -> bool:
    """`text` is there, on one line."""
    return len(text.splitlines()) == 1 and "SECOND" in text


def to(client: SatoriNostr, sender: Keys, content: str) -> str:
    return encrypt_json(content, client._keys.public_key(), sender)


@pytest.mark.asyncio
@pytest.mark.parametrize("ask", ["discover", "find"])
async def test_an_announcement_that_cannot_be_read(relay, capsys, ask):
    author = Keys.generate()
    relay.events.append(json.loads(signed(
        author, KIND_DATASTREAM_ANNOUNCE, UNKNOWN_KEY,
        [["d", "s"], ["satori", "datastream"]]).as_json()))
    client = client_of(relay.url)
    await client.start()
    try:
        capsys.readouterr()
        if ask == "discover":
            assert await client.discover_datastreams() == []
        else:
            assert await client.find_datastreams(
                [(author.public_key().to_hex(), "s")]) == {}
        assert one_line(capsys.readouterr().out)
    finally:
        await client.stop()


def a_payment(client, sender):
    return signed(sender, KIND_PAYMENT, to(client, sender, UNKNOWN_KEY))


def a_subscription(client, sender):
    return signed(sender, KIND_SUBSCRIPTION_ANNOUNCE, UNKNOWN_KEY)


@pytest.mark.asyncio
@pytest.mark.parametrize("event", [a_payment, a_subscription])
async def test_an_event_that_cannot_be_read(capsys, event):
    client = client_of("ws://unused")
    await client._handle_event(event(client, Keys.generate()))
    assert one_line(capsys.readouterr().out)


@pytest.mark.asyncio
async def test_an_observation_that_cannot_be_handled(monkeypatch, capsys):
    async def fails(_):
        raise ValueError(TEXT)
    client = client_of("ws://unused")
    monkeypatch.setattr(client._observation_queue, "put", fails)
    await client._handle_event(signed(
        Keys.generate(), KIND_DATASTREAM_DATA,
        json.dumps({"stream_name": "s", "timestamp": 1, "value": 1,
                    "seq_num": 1})))
    assert one_line(capsys.readouterr().out)


@pytest.mark.asyncio
@pytest.mark.parametrize("decrypt, kind", [
    ("decrypt_observation", KIND_DATASTREAM_DATA),
    ("decrypt_payment", KIND_PAYMENT),
])
async def test_an_event_that_cannot_be_decrypted(
        monkeypatch, capsys, decrypt, kind):
    def fails(*_):
        raise EncryptionError(TEXT)
    monkeypatch.setattr(client_module, decrypt, fails)
    client = client_of("ws://unused")
    await client._handle_event(signed(
        Keys.generate(), kind, "x",
        [["p", client.pubkey()], ["stream", "s"]]))
    assert one_line(capsys.readouterr().out)


@pytest.mark.asyncio
async def test_a_listener_that_fails(capsys):
    class Notifications:
        async def next(self):
            raise ValueError(TEXT)
    await client_of("ws://unused")._event_listener(Notifications())
    assert one_line(capsys.readouterr().out)


@pytest.mark.asyncio
async def test_a_setup_handler_that_fails(caplog):
    async def handler(event):
        raise ValueError(event["content"])
    await SatoriNostr._run_signal(handler, {"content": TEXT})
    assert one_line(caplog.records[-1].getMessage())


def listed(url: str) -> str:
    return f"{url}/{TEXT}"


@pytest.mark.asyncio
async def test_a_queue_that_drops_names_its_relays(monkeypatch, caplog):
    monkeypatch.setattr(client_module, "QUEUE_BYTE_BUDGET", 0)
    client = client_of(listed("ws://unused"))
    with caplog.at_level(logging.WARNING):
        await client._subscription_queue.put("an event")
    assert one_line(caplog.records[-1].getMessage())
    client._subscription_queue.end()


@pytest.mark.asyncio
async def test_a_cut_discovery_names_its_relays(monkeypatch, relay):
    monkeypatch.setattr(client_module, "DISCOVERY_BYTE_BUDGET", 0)
    relay.events.append(json.loads(signed(
        Keys.generate(), KIND_DATASTREAM_ANNOUNCE, "{}",
        [["d", "s"], ["satori", "datastream"]]).as_json()))
    client = client_of(listed(relay.url))
    await client.start()
    try:
        with pytest.raises(DiscoveryCut) as cut:
            await client.discover_datastreams()
        assert one_line(str(cut.value))
    finally:
        await client.stop()


def test_a_url_that_prints_is_named_bare():
    assert client_module._named(["ws://a", "ws://b"]) == "ws://a, ws://b"
