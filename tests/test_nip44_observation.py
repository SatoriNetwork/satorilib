"""An observation Ingest publishes (central ingest/SPEC.md part 3): kind 34601, NIP-44 from Ingest's key to the
neuron's, no `p` tag, tags d=<label> and satori=observation. The events here are made by Ingest's own code
(central ingest/satori_ingest: event.py, crypto.py, neuron.py), not a copy of it: the suite skips without that
checkout (SATORI_INGEST_DIR, else /code/Satori/central/ingest).

The p-tagged NIP-04 delivery (`deliver_observation`) and the NIP-04 content with no `p` tag are held as they were.
"""
import asyncio
import json
import os
import sys
from pathlib import Path

import pytest
import pytest_asyncio
from nostr_sdk import EventBuilder, Keys, Kind, PublicKey, Tag

from satorilib.satori_nostr import SatoriNostr, SatoriNostrConfig
from satorilib.satori_nostr.encryption import encrypt_observation

INGEST_DIR = Path(os.environ.get("SATORI_INGEST_DIR", "/code/Satori/central/ingest"))
NAME = "owntracks-ab-location"
POINT = {"_type": "location", "lat": 51.5, "lon": -0.1, "tst": 1765950000, "tid": "ab", "acc": 12, "batt": 81,
         "bs": 1, "conn": "w", "vel": 0, "topic": "owntracks/me/ab"}


@pytest.fixture(scope="module")
def ingest():
    """Ingest's own `event` and `neuron` modules."""
    if not (INGEST_DIR / "satori_ingest" / "event.py").exists():
        pytest.skip(f"no Ingest code at {INGEST_DIR} (SATORI_INGEST_DIR)")
    added = [str(INGEST_DIR), str(INGEST_DIR.parent)]     # its identity.py takes NIP-98's verifier from Central's src
    sys.path[:0] = added
    try:
        from satori_ingest import event, neuron
    finally:
        for path in added:
            sys.path.remove(path)
    return event, neuron


@pytest.fixture
def ingest_keys():
    return Keys.generate()


@pytest.fixture
def neuron_keys():
    return Keys.generate()


def made(ingest, ingest_keys, neuron_pub, name=NAME, point=POINT):
    """The event Ingest publishes for this neuron's point of this stream."""
    return ingest[0].Signer(ingest_keys, lambda: point["tst"] + 5).observation(neuron_pub, name, point)


def reframed(ev, ingest_keys, content=None, tags=None):
    """Ingest's event with its content or tags changed, signed by Ingest's key again."""
    return EventBuilder(Kind(34601), ev.content() if content is None else content).tags(
        [Tag.parse(t) for t in (tags if tags is not None else [t.to_vec() for t in ev.tags()])]
    ).finalize(ingest_keys)


def neuron_client(keys, url="ws://127.0.0.1:1"):
    """A client that is not started (its relay is nowhere) unless given a relay."""
    return SatoriNostr(SatoriNostrConfig(keys=keys.secret_key().to_hex(), relay_urls=[url]))


def queued(client):
    out = []
    while not client._observation_queue.empty():
        out.append(client._observation_queue.get_nowait())
    return out


class TestNip44FromIngest:
    @pytest.mark.asyncio
    async def test_the_neuron_reads_it_as_the_stream_value_and_seq_num_ingest_put_in(self, ingest, ingest_keys, neuron_keys):
        ev = made(ingest, ingest_keys, neuron_keys.public_key().to_hex())
        assert [t[0] for t in (x.to_vec() for x in ev.tags())] == ["d", "satori"]  # no p: the shape under test
        client = neuron_client(neuron_keys)
        await client._handle_event(ev)
        (got,) = queued(client)
        assert got.stream_name == NAME
        assert got.observation.stream_name == NAME
        assert got.observation.value == POINT
        assert got.observation.seq_num == POINT["tst"]
        assert got.observation.timestamp == POINT["tst"]
        assert got.nostr_pubkey == ingest_keys.public_key().to_hex()
        assert got.event_id == ev.id().to_hex()
        assert got.paid is False  # a paid delivery makes the market pay a voucher; this is no purchase
        assert got.observation.to_dict() == ingest[1].read(neuron_keys, ev)  # Ingest's own reading of it
        assert client.get_statistics()["observations_received"] == 1

    @pytest.mark.asyncio
    async def test_an_event_for_another_key_is_dropped(self, ingest, ingest_keys, neuron_keys, capsys):
        other = Keys.generate()
        ev = made(ingest, ingest_keys, other.public_key().to_hex())
        client = neuron_client(neuron_keys)
        await client._handle_event(ev)
        assert queued(client) == []
        assert client.get_statistics()["observations_received"] == 0
        assert "Failed to decrypt observation" in capsys.readouterr().out

    @pytest.mark.asyncio
    @pytest.mark.parametrize("damage", ["garbage", "flipped", "truncated"])
    async def test_a_bad_ciphertext_is_dropped(self, ingest, ingest_keys, neuron_keys, damage, capsys):
        ev = made(ingest, ingest_keys, neuron_keys.public_key().to_hex())
        c = ev.content()
        content = {"garbage": "not a ciphertext at all", "flipped": c[:-4] + ("AAAA" if c[-4:] != "AAAA" else "BBBB"),
                   "truncated": c[:len(c) // 2]}[damage]
        client = neuron_client(neuron_keys)
        await client._handle_event(reframed(ev, ingest_keys, content=content))
        assert queued(client) == []
        assert client.get_statistics()["observations_received"] == 0
        assert "Failed to decrypt observation" in capsys.readouterr().out

    @pytest.mark.asyncio
    @pytest.mark.parametrize("inside", [{"stream_name": NAME}, [1, 2], "text", 7])
    async def test_a_ciphertext_that_opens_to_no_observation_is_dropped(self, ingest, ingest_keys, neuron_keys, inside):
        neuron_pub = neuron_keys.public_key().to_hex()
        ev = made(ingest, ingest_keys, neuron_pub)
        sealed = ingest[0].crypto.encrypt(ingest_keys.secret_key().to_hex(), neuron_pub, json.dumps(inside))
        client = neuron_client(neuron_keys)
        await client._handle_event(reframed(ev, ingest_keys, content=sealed))
        assert queued(client) == []

    @pytest.mark.asyncio
    async def test_the_same_event_twice_is_one_observation(self, ingest, ingest_keys, neuron_keys):
        ev = made(ingest, ingest_keys, neuron_keys.public_key().to_hex())
        client = neuron_client(neuron_keys)
        await client._handle_event(ev)
        await client._handle_event(ev)
        assert len(queued(client)) == 1


class TestNip04AsBefore:
    def deliveries(self, provider, buyer_pub, value="101.5", seq=7, p=True, d=None):
        """What `deliver_observation` makes: the value NIP-04 encrypted to the buyer, `p` the buyer."""
        tags = [["d", d or f"paid-stream:{buyer_pub}"], ["stream", "paid-stream"], ["seq", str(seq)],
                ["timestamp", "1792100000"], ["satori", "observation"]]
        if p:
            tags.insert(1, ["p", buyer_pub])
        return EventBuilder(Kind(34601), encrypt_observation(value, PublicKey.parse(buyer_pub), provider)).tags(
            [Tag.parse(t) for t in tags]).finalize(provider)

    @pytest.mark.asyncio
    async def test_a_p_tagged_delivery_to_us_is_a_paid_observation(self, neuron_keys):
        provider = Keys.generate()
        client = neuron_client(neuron_keys)
        await client._handle_event(self.deliveries(provider, neuron_keys.public_key().to_hex()))
        (got,) = queued(client)
        assert (got.stream_name, got.observation.value, got.observation.seq_num, got.observation.timestamp) == (
            "paid-stream", "101.5", 7, 1792100000)
        assert got.nostr_pubkey == provider.public_key().to_hex()
        assert got.paid is True

    @pytest.mark.asyncio
    async def test_a_p_tagged_delivery_to_another_is_skipped(self, neuron_keys, capsys):
        provider, other = Keys.generate(), Keys.generate()
        client = neuron_client(neuron_keys)
        await client._handle_event(self.deliveries(provider, other.public_key().to_hex()))
        assert queued(client) == []
        assert capsys.readouterr().out == ""  # skipped before any decrypting

    @pytest.mark.asyncio
    async def test_a_p_tagged_delivery_that_will_not_decrypt_is_dropped(self, neuron_keys, capsys):
        provider = Keys.generate()
        neuron_pub = neuron_keys.public_key().to_hex()
        ev = self.deliveries(provider, neuron_pub)
        bad = reframed(ev, provider, content="AAAA?iv=BBBB")
        client = neuron_client(neuron_keys)
        await client._handle_event(bad)
        assert queued(client) == []
        assert "Failed to decrypt observation" in capsys.readouterr().out

    @pytest.mark.asyncio
    async def test_nip04_content_with_no_p_tag_is_still_read_as_nip04(self, neuron_keys):
        """The old rule let it through with paid false; a NIP-04 ciphertext (`...?iv=...`) is not NIP-44."""
        provider = Keys.generate()
        client = neuron_client(neuron_keys)
        await client._handle_event(self.deliveries(provider, neuron_keys.public_key().to_hex(), p=False, d="paid-stream"))
        (got,) = queued(client)
        assert (got.stream_name, got.observation.value, got.observation.seq_num) == ("paid-stream", "101.5", 7)
        assert got.paid is False

    @pytest.mark.asyncio
    async def test_plain_json_is_still_a_free_observation(self, neuron_keys):
        provider = Keys.generate()
        body = {"stream_name": "free", "timestamp": 1, "value": 2.5, "seq_num": 3}
        ev = EventBuilder(Kind(34601), json.dumps(body)).tags([Tag.parse(["d", "free"])]).finalize(provider)
        client = neuron_client(neuron_keys)
        await client._handle_event(ev)
        (got,) = queued(client)
        assert got.observation.to_dict() == body and got.paid is False


class TestFollowingIngest:
    """Following (Ingest's key, label) is `set_followed_streams` as it is: kinds, authors and #d."""

    @pytest_asyncio.fixture
    async def pair(self, relay, neuron_keys, ingest_keys):
        neuron = neuron_client(neuron_keys, relay.url)
        publisher = SatoriNostr(SatoriNostrConfig(keys=ingest_keys.secret_key().to_hex(), relay_urls=[relay.url]))
        await neuron.start()
        await publisher.start()
        yield neuron, publisher
        await neuron.stop()
        await publisher.stop()

    @pytest.mark.asyncio
    async def test_a_neuron_that_follows_the_label_gets_that_stream_through_a_relay(
            self, ingest, relay, pair, ingest_keys, neuron_keys):
        neuron, publisher = pair
        ingest_pub, neuron_pub = ingest_keys.public_key().to_hex(), neuron_keys.public_key().to_hex()
        label = ingest[1].stream_label(neuron_keys, ingest_pub, NAME)
        await neuron.set_followed_streams([(ingest_pub, label)])
        other_point = dict(POINT, tst=POINT["tst"] + 1)
        for ev in (made(ingest, ingest_keys, neuron_pub, "owntracks-ab-transition", other_point),  # not followed
                   made(ingest, ingest_keys, neuron_pub)):
            out = await publisher._client.send_event(ev)
            assert out.success
        async def first():
            async for inbound in neuron.observations():
                return inbound
        got = await asyncio.wait_for(first(), timeout=10)
        assert got.stream_name == NAME  # the name inside the event: the d tag is the label
        assert got.observation.value == POINT
        assert got.observation.seq_num == POINT["tst"]
        assert got.nostr_pubkey == ingest_pub
        assert got.event_id in {e["id"] for e in relay.events}
        await asyncio.sleep(0.3)
        assert queued(neuron) == []  # and the other stream's event, which it did not follow, never came
