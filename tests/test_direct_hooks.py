"""What satorilib gives a neuron's direct links (WebRTC between neurons; the neuron's direct.py, the app's direct.js):

- the config flag `direct`, off by default: a client that has not been handed a link handler promises none;
- the announcement tag ["direct", "webrtc"], on a live announcement with the flag on, never on a tombstone;
- kind 25050 (the setup of a link) in the personal filter with the flag on, and its dispatch to the handler, which a slow or
  failing setup must not hold up the observations behind it;
- the record hook: every public event we sign reaches it (the neuron's Direct.record), as the event's dict;
- find_direct_providers: which providers' latest announcements carry the tag (find_datastreams drops tags).

On the suite's in-process relay (tests/mini_relay.py).
"""
import asyncio
import json
import time

import pytest
from nostr_sdk import EventBuilder, Keys, Kind, Tag, Timestamp

from satorilib.satori_nostr import SatoriNostr, SatoriNostrConfig
from satorilib.satori_nostr.models import (
    DIRECT_TAG,
    KIND_DATASTREAM_ANNOUNCE,
    KIND_SIGNAL,
    DatastreamMetadata,
    DatastreamObservation,
)
from tests.mini_relay import MiniRelay

DIRECT = ["direct", "webrtc"]


def metadata(keys: Keys, name: str = "test-stream", **overrides) -> DatastreamMetadata:
    fields = dict(
        stream_name=name, nostr_pubkey=keys.public_key().to_hex(), name=name, description="",
        encrypted=False, price_per_obs=0, created_at=int(time.time()), cadence_seconds=60,
        tags=["test"], metadata=None)
    fields.update(overrides)
    return DatastreamMetadata(**fields)


def observation(name: str = "test-stream", seq: int = 1) -> DatastreamObservation:
    return DatastreamObservation(stream_name=name, timestamp=int(time.time()), value=seq, seq_num=seq)


def client_of(keys: Keys, relay: MiniRelay, **config) -> SatoriNostr:
    return SatoriNostr(SatoriNostrConfig(
        keys=keys.secret_key().to_hex(), relay_urls=[relay.url], **config))


async def until(check, seconds: float = 5.0):
    """Wait for check() to be truthy: the value, or fail with the wait."""
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        got = check()
        if got:
            return got
        await asyncio.sleep(0.02)
    raise AssertionError("waited %.0f s for it" % seconds)


async def started(keys: Keys, relay: MiniRelay, **config) -> SatoriNostr:
    """A started client whose first request the relay has registered (a signal sent before it would be missed)."""
    before = relay.req_count
    client = client_of(keys, relay, **config)
    await client.start()
    await until(lambda: relay.req_count > before)
    return client


async def send_signal(sender: SatoriNostr, to: Keys, content: str = "setup") -> str:
    """A kind 25050 from `sender` to `to`: what the other end of a link sends through the relays."""
    builder = EventBuilder(Kind(KIND_SIGNAL), content).tags([Tag.parse(["p", to.public_key().to_hex()])])
    return (await sender._send_builder(builder)).id().to_hex()


def announcement(keys: Keys, name: str, created_at: int, tags: list[list[str]] | None = None, deleted: bool = False) -> dict:
    """A signed announcement the relay holds (as another publisher left it), `tags` after the usual."""
    all_tags = [["d", name], ["satori", "datastream"]] + (tags or []) + ([["status", "deleted"]] if deleted else [])
    builder = (EventBuilder(Kind(KIND_DATASTREAM_ANNOUNCE), metadata(keys, name).to_json())
               .tags([Tag.parse(t) for t in all_tags]).custom_created_at(Timestamp.from_secs(created_at)))
    return json.loads(builder.finalize(keys).as_json())


# =========================================================================
# the flag and the constants
# =========================================================================

class TestFlagAndConstants:
    def test_direct_is_off_unless_asked_for(self):
        assert SatoriNostrConfig(keys="00" * 32, relay_urls=[]).direct is False
        assert SatoriNostrConfig(keys="00" * 32, relay_urls=[], direct=True).direct is True

    def test_the_wire_names(self):
        assert KIND_SIGNAL == 25050
        assert list(DIRECT_TAG) == DIRECT


# =========================================================================
# the announcement tag
# =========================================================================

class TestAnnounceTag:
    @pytest.mark.asyncio
    async def test_a_live_announcement_carries_it_with_the_flag_on(self, relay, provider_keys):
        client = await started(provider_keys, relay, direct=True)
        try:
            await client.announce_datastream(metadata(provider_keys))
            [event] = [e for e in relay.events if e["kind"] == KIND_DATASTREAM_ANNOUNCE]
            assert event["tags"] == [["d", "test-stream"], ["satori", "datastream"], ["t", "test"],
                                     ["stream", "satori:stream:test-stream"], DIRECT]
        finally:
            await client.stop()

    @pytest.mark.asyncio
    async def test_a_tombstone_never_does(self, relay, provider_keys):
        client = await started(provider_keys, relay, direct=True)
        try:
            await client.announce_datastream(metadata(provider_keys), deleted=True)
            [event] = [e for e in relay.events if e["kind"] == KIND_DATASTREAM_ANNOUNCE]
            assert DIRECT not in event["tags"]
            assert ["status", "deleted"] in event["tags"]
        finally:
            await client.stop()

    @pytest.mark.asyncio
    async def test_the_flag_off_leaves_the_announcement_as_it_was(self, relay, provider_keys):
        client = await started(provider_keys, relay)
        try:
            await client.announce_datastream(metadata(provider_keys))
            [event] = [e for e in relay.events if e["kind"] == KIND_DATASTREAM_ANNOUNCE]
            assert event["tags"] == [["d", "test-stream"], ["satori", "datastream"], ["t", "test"],
                                     ["stream", "satori:stream:test-stream"]]
        finally:
            await client.stop()


# =========================================================================
# kind 25050: the personal filter and the dispatch
# =========================================================================

class TestSignalDispatch:
    @pytest.mark.asyncio
    async def test_a_signal_to_us_reaches_the_handler_as_the_events_dict(self, relay, provider_keys, subscriber_keys):
        got = []

        async def handler(event):
            got.append(event)

        us = await started(provider_keys, relay, direct=True)
        us.set_direct_hooks(on_signal=handler)
        peer = await started(subscriber_keys, relay)
        try:
            sent = await send_signal(peer, provider_keys, "an offer")
            [event] = await until(lambda: got)
            assert event["id"] == sent
            assert event["kind"] == KIND_SIGNAL
            assert event["pubkey"] == subscriber_keys.public_key().to_hex()
            assert event["content"] == "an offer"
            assert ["p", provider_keys.public_key().to_hex()] in event["tags"]
            assert event == next(e for e in relay.events if e["id"] == sent)  # whole, with its signature
        finally:
            await peer.stop()
            await us.stop()

    @pytest.mark.asyncio
    async def test_a_signal_to_someone_else_does_not(self, relay, provider_keys, subscriber_keys):
        got = []
        us = await started(provider_keys, relay, direct=True)
        us.set_direct_hooks(on_signal=lambda e: got.append(e) or asyncio.sleep(0))
        peer = await started(subscriber_keys, relay)
        try:
            await send_signal(peer, Keys.generate())
            await asyncio.sleep(0.5)
            assert got == []
        finally:
            await peer.stop()
            await us.stop()

    @pytest.mark.asyncio
    async def test_with_the_flag_off_it_is_not_asked_for(self, relay, provider_keys, subscriber_keys):
        got = []
        us = await started(provider_keys, relay)  # direct off
        us.set_direct_hooks(on_signal=lambda e: got.append(e) or asyncio.sleep(0))
        peer = await started(subscriber_keys, relay)
        try:
            await send_signal(peer, provider_keys)
            await asyncio.sleep(0.5)
            assert got == []
        finally:
            await peer.stop()
            await us.stop()

    @pytest.mark.asyncio
    async def test_no_handler_no_trouble(self, relay, provider_keys, subscriber_keys):
        us = await started(provider_keys, relay, direct=True)
        peer = await started(subscriber_keys, relay)
        try:
            await send_signal(peer, provider_keys)
            await peer.announce_datastream(metadata(subscriber_keys))
            await peer.publish_observation(observation(), metadata(subscriber_keys))
            got = await asyncio.wait_for(us._observation_queue.get(), 5)  # the listener still runs
            assert got.observation.seq_num == 1
        finally:
            await peer.stop()
            await us.stop()

    @pytest.mark.asyncio
    async def test_a_setup_that_waits_holds_nothing_up(self, relay, provider_keys, subscriber_keys):
        """An offer is answered after ICE gathers: seconds. The observations behind it come at once."""
        release = asyncio.Event()
        began = []

        async def handler(event):
            began.append(event["id"])
            await release.wait()

        us = await started(provider_keys, relay, direct=True)
        us.set_direct_hooks(on_signal=handler)
        peer = await started(subscriber_keys, relay)
        try:
            await send_signal(peer, provider_keys)
            await until(lambda: began)
            await peer.publish_observation(observation(seq=7), metadata(subscriber_keys))
            got = await asyncio.wait_for(us._observation_queue.get(), 5)
            assert got.observation.seq_num == 7
            assert not release.is_set()
        finally:
            release.set()
            await peer.stop()
            await us.stop()

    @pytest.mark.asyncio
    async def test_a_handler_that_fails_does_not_stop_the_listener(self, relay, provider_keys, subscriber_keys, caplog):
        calls = []

        async def handler(event):
            calls.append(event["id"])
            raise RuntimeError("the setup broke")

        us = await started(provider_keys, relay, direct=True)
        us.set_direct_hooks(on_signal=handler)
        peer = await started(subscriber_keys, relay)
        try:
            await send_signal(peer, provider_keys, "one")
            await send_signal(peer, provider_keys, "two")
            await until(lambda: len(calls) == 2)  # the second still came
            await peer.publish_observation(observation(seq=3), metadata(subscriber_keys))
            got = await asyncio.wait_for(us._observation_queue.get(), 5)
            assert got.observation.seq_num == 3
            assert "direct setup handler failed: RuntimeError('the setup broke')" in caplog.text  # said, not left to asyncio's "never retrieved"
        finally:
            await peer.stop()
            await us.stop()

    @pytest.mark.asyncio
    async def test_stopping_the_client_ends_a_setup_in_flight(self, relay, provider_keys, subscriber_keys):
        began, ended = [], []

        async def handler(event):
            began.append(event["id"])
            try:
                await asyncio.sleep(60)
            except asyncio.CancelledError:
                ended.append(event["id"])
                raise

        us = await started(provider_keys, relay, direct=True)
        us.set_direct_hooks(on_signal=handler)
        peer = await started(subscriber_keys, relay)
        try:
            await send_signal(peer, provider_keys)
            await until(lambda: began)
        finally:
            await peer.stop()
            await us.stop()
        assert ended == began


# =========================================================================
# the record hook
# =========================================================================

class TestRecordHook:
    @pytest.mark.asyncio
    async def test_every_public_event_we_sign_reaches_it_whole(self, relay, provider_keys):
        seen = []
        client = await started(provider_keys, relay, direct=True)
        client.set_direct_hooks(record=seen.append)
        try:
            meta = metadata(provider_keys)
            await client.announce_datastream(meta)
            await client.publish_observation(observation(seq=1), meta)
            await client.announce_datastream(metadata(provider_keys, "gone"), deleted=True)  # a slot of its own: the relay keeps one event a slot
            await client.publish_relay_list(["wss://relay.example"])
            await client.publish_observation(observation("paid", seq=2), metadata(provider_keys, "paid", price_per_obs=5, encrypted=True))
            kept = {e["id"]: e for e in relay.events}
            assert [e["kind"] for e in seen] == [34600, 34601, 34600, 10002, 34601]
            assert len(seen) == len(kept) == 5
            for e in seen:
                assert e == kept[e["id"]]  # the dict of the signed event, signature and all
                assert e["pubkey"] == provider_keys.public_key().to_hex()
        finally:
            await client.stop()

    @pytest.mark.asyncio
    async def test_what_is_addressed_to_one_buyer_is_not_public(self, relay, provider_keys, subscriber_keys):
        seen = []
        client = await started(provider_keys, relay, direct=True)
        client.set_direct_hooks(record=seen.append)
        try:
            await client.deliver_observation(observation(), subscriber_keys.public_key().to_hex())
            await client.unsubscribe_datastream("test-stream", subscriber_keys.public_key().to_hex())
            assert len(relay.events) == 2 and seen == []
        finally:
            await client.stop()

    @pytest.mark.asyncio
    async def test_an_event_no_relay_took_is_still_ours_to_serve(self, relay, provider_keys):
        """A link works when the relays do not: the event is signed whether or not a relay accepts it."""
        seen = []
        client = await started(provider_keys, relay, direct=True)
        client.set_direct_hooks(record=seen.append)
        try:
            await relay.stop()
            assert await client.publish_observation(observation(), metadata(provider_keys)) == []
            assert [e["kind"] for e in seen] == [34601]
        finally:
            await client.stop()

    @pytest.mark.asyncio
    async def test_a_hook_that_fails_does_not_fail_the_publish(self, relay, provider_keys, caplog):
        def broken(event):
            raise RuntimeError("the hook broke")

        client = await started(provider_keys, relay, direct=True)
        client.set_direct_hooks(record=broken)
        try:
            ids = await client.publish_observation(observation(), metadata(provider_keys))
            assert len(ids) == 1 and ids[0] in {e["id"] for e in relay.events}
            assert await client.announce_datastream(metadata(provider_keys)) is not None
            assert "direct record hook failed: the hook broke" in caplog.text
        finally:
            await client.stop()

    @pytest.mark.asyncio
    async def test_hooks_can_be_taken_away(self, relay, provider_keys):
        seen = []
        client = await started(provider_keys, relay, direct=True)
        client.set_direct_hooks(record=seen.append)
        try:
            await client.publish_observation(observation(seq=1), metadata(provider_keys))
            client.set_direct_hooks()
            await client.publish_observation(observation(seq=2), metadata(provider_keys))
            assert len(seen) == 1
        finally:
            await client.stop()


# =========================================================================
# publish_event: an event someone else signed
# =========================================================================

class TestPublishEvent:
    """The neuron's Direct signs its setup messages itself (kind 25050, with its own key and timestamps) and hands the signed
    dict on: the client sends it to its relays as it is."""

    @staticmethod
    def signed_by(signer: Keys, to: Keys, content: str = "an answer") -> dict:
        builder = EventBuilder(Kind(KIND_SIGNAL), content).tags([Tag.parse(["p", to.public_key().to_hex()])])
        return json.loads(builder.finalize(signer).as_json())

    @pytest.mark.asyncio
    async def test_an_event_signed_elsewhere_reaches_the_relay_unchanged(self, relay, provider_keys):
        signer = Keys.generate()
        event = self.signed_by(signer, Keys.generate())
        client = await started(provider_keys, relay)
        try:
            assert await client.publish_event(event) is True
            [held] = relay.events
            assert held == event  # id, signature, created_at, tags: as signed by the other key
            assert held["pubkey"] == signer.public_key().to_hex() != provider_keys.public_key().to_hex()
        finally:
            await client.stop()

    @pytest.mark.asyncio
    async def test_it_does_not_go_to_the_record_hook(self, relay, provider_keys):
        """The hook is for the public events this client signs; a setup message is neither public nor its own."""
        seen = []
        client = await started(provider_keys, relay, direct=True)
        client.set_direct_hooks(record=seen.append)
        try:
            assert await client.publish_event(self.signed_by(Keys.generate(), Keys.generate())) is True
            assert len(relay.events) == 1 and seen == []
        finally:
            await client.stop()

    @pytest.mark.asyncio
    async def test_false_when_no_relay_took_it(self, relay, provider_keys):
        client = await started(provider_keys, relay)
        try:
            await relay.stop()
            assert await client.publish_event(self.signed_by(Keys.generate(), Keys.generate())) is False
        finally:
            await client.stop()

    @pytest.mark.asyncio
    async def test_a_client_that_is_not_running_raises(self, relay, provider_keys):
        event = self.signed_by(Keys.generate(), Keys.generate())
        never = client_of(provider_keys, relay)
        with pytest.raises(RuntimeError, match="Client not running"):
            await never.publish_event(event)
        stopped = await started(provider_keys, relay)
        await stopped.stop()
        with pytest.raises(RuntimeError, match="Client not running"):
            await stopped.publish_event(event)


# =========================================================================
# which providers take links
# =========================================================================

class TestFindDirectProviders:
    @pytest.mark.asyncio
    async def test_the_providers_whose_latest_announcement_carries_the_tag(self, relay, subscriber_keys):
        now = int(time.time())
        tagged, plain, later_plain, later_tagged, gone = (Keys.generate() for _ in range(5))
        relay.events += [
            announcement(tagged, "s", now - 10, [DIRECT]),
            announcement(plain, "s", now - 10),
            announcement(later_plain, "s", now - 100, [DIRECT]),  # it took links, then it stopped
            announcement(later_plain, "s", now - 10),
            announcement(later_tagged, "s", now - 100),
            announcement(later_tagged, "s", now - 10, [DIRECT]),
            announcement(gone, "s", now - 10, [DIRECT], deleted=True),  # a tombstone says nothing of links
        ]
        pairs = [(k.public_key().to_hex(), "s") for k in (tagged, plain, later_plain, later_tagged, gone)]
        client = await started(subscriber_keys, relay)
        try:
            assert await client.find_direct_providers(pairs) == {
                tagged.public_key().to_hex(), later_tagged.public_key().to_hex()}
        finally:
            await client.stop()

    @pytest.mark.asyncio
    async def test_one_tagged_stream_of_a_provider_is_enough_and_one_of_their_streams_is_asked_for(self, relay, subscriber_keys):
        now = int(time.time())
        both, other = Keys.generate(), Keys.generate()
        relay.events += [announcement(both, "a", now - 10), announcement(both, "b", now - 20, [DIRECT]),
                         announcement(other, "a", now - 10, [DIRECT])]
        client = await started(subscriber_keys, relay)
        try:
            who = lambda *pairs: client.find_direct_providers([(k.public_key().to_hex(), n) for k, n in pairs])
            assert await who((both, "a"), (both, "b")) == {both.public_key().to_hex()}
            assert await who((both, "a")) == set()  # a stream not asked about is not read
            assert await who((other, "b")) == set()  # one it never announced
            assert await who() == set()
        finally:
            await client.stop()

    @pytest.mark.asyncio
    async def test_a_tag_with_more_after_it_still_says_so(self, relay, subscriber_keys):
        provider = Keys.generate()
        relay.events.append(announcement(provider, "s", int(time.time()) - 5, [DIRECT + ["v2"]]))
        client = await started(subscriber_keys, relay)
        try:
            assert await client.find_direct_providers([(provider.public_key().to_hex(), "s")]) == {provider.public_key().to_hex()}
        finally:
            await client.stop()

    @pytest.mark.asyncio
    async def test_not_running_raises_like_its_sisters(self, relay, subscriber_keys):
        client = client_of(subscriber_keys, relay)
        with pytest.raises(RuntimeError):
            await client.find_direct_providers([])
