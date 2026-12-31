"""What a client's nostr-sdk Client takes in before our code reads it (client._new_client and _fetch), over a real
socket: a relay of the test's own, which sends what it is told to, more than it was asked for included."""
import asyncio
import contextlib
import json
import time

import pytest
from nostr_sdk import DatabaseEventStatus, EventBuilder, EventId, Keys, Kind, NostrSdkError, PublicKey, Tag
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from satorilib.satori_nostr import DatastreamMetadata, DatastreamObservation, SatoriNostr, SatoriNostrConfig
from satorilib.satori_nostr import client as client_module

KiB = 1024
HISTORY = 34610


@pytest.fixture(autouse=True)
def clients_of_its_own(monkeypatch):
    """Each test builds its Clients, so what it sees is what one is built with."""
    pool, links = [], []
    monkeypatch.setattr(client_module, "_idle_clients", pool)
    monkeypatch.setattr(client_module, "_idle_link_clients", links)
    yield
    KEPT.extend(pool + links)  # a nostr-sdk Client is never let go of (client._idle_clients)


KEPT: list = []


@contextlib.asynccontextmanager
async def scripted_relay(answer):
    """A relay on loopback: to each REQ it sends answer(filters), events as JSON (each as it is, the spaces before it
    included; one given as (subscription id, event) goes under that id), then EOSE. `all_sent` is set once the client has answered a ping sent behind them, so it has taken them
    off the socket."""
    all_sent = asyncio.Event()

    async def handler(ws):
        pings = set()

        async def ponged(pong):
            await pong
            all_sent.set()
        with contextlib.suppress(ConnectionClosed):
            async for text in ws:
                m = json.loads(text)
                if m[0] == "REQ":
                    events = answer(m[2:])
                    for event in events:
                        sub, event = event if isinstance(event, tuple) else (m[1], event)
                        await ws.send('["EVENT",%s,%s]' % (json.dumps(sub), event))
                    await ws.send(json.dumps(["EOSE", m[1]]))
                    if events:
                        pings.add(asyncio.ensure_future(ponged(await ws.ping())))
    async with serve(handler, "127.0.0.1", 0, max_size=None, compression=None) as server:
        url = "ws://127.0.0.1:%d" % server.sockets[0].getsockname()[1]
        yield url, all_sent


def made(*urls: str, link: bool = False) -> SatoriNostr:
    return SatoriNostr(SatoriNostrConfig(keys=Keys.generate().secret_key().to_hex(), relay_urls=list(urls),
                                         follow_public=False, link=link))


def to_us(client: SatoriNostr, i: int, size: int = 0, tagged: int = 2, kind: int = 34602) -> str:
    """An event addressed to `client`, of exactly `size` bytes of JSON where one is given, with `tagged` tags."""
    tags = [Tag.parse(["p", client.pubkey()]), Tag.parse(["d", str(i)])]
    tags += [Tag.parse(["t", str(n)]) for n in range(tagged - len(tags))]
    keys = Keys.generate()

    def event(content: str) -> str:
        return EventBuilder(Kind(kind), content).tags(tags).finalize(keys).as_json()
    if not size:
        return event("x")
    return event("x" * (size - len(event(""))))


async def until(said, seconds: float = 30) -> None:
    end = time.monotonic() + seconds
    while not await said():
        assert time.monotonic() < end, "not within %s s" % seconds
        await asyncio.sleep(0.02)


async def read_of(events: list, *, nobody_reading_until_all_are_in: bool = False,
                  link: bool = False) -> tuple[list, list]:
    """A client's read of `events`, sent it by a relay: the ids it handled, and the ids sent."""
    handled: list = []
    go = asyncio.Event()
    async with scripted_relay(lambda filters: list(sent) if any("#p" in f for f in filters) else []) as (url, in_):
        client = made(url, link=link)
        sent = [make(client) for make in events]
        ids = [json.loads(e)["id"] for e in sent]

        async def handle(event):
            handled.append(event.id().to_hex())
        client._handle_event = handle
        listen = client._event_listener

        async def held(notifications):
            await go.wait()
            await listen(notifications)
        if nobody_reading_until_all_are_in:
            client._event_listener = held
        await client.start()
        try:
            await asyncio.wait_for(in_.wait(), 30)
            if nobody_reading_until_all_are_in:
                # the library has read them; wait till it has filed the last too
                async def filed():
                    status = await client._client.database().check_id(EventId.parse(ids[-1]))
                    return status == DatabaseEventStatus.SAVED
                await until(filed)
                await asyncio.sleep(0.3)
                go.set()
            count, since = -1, time.monotonic()

            async def quiet():
                nonlocal count, since
                if len(handled) != count:
                    count, since = len(handled), time.monotonic()
                return handled and handled[-1] == ids[-1] and time.monotonic() - since > 0.5
            await until(quiet)
        finally:
            await client.stop()
    return handled, ids


class TestAnEvent:

    @pytest.mark.asyncio
    @pytest.mark.parametrize("most, link", [(8 * KiB, False), (24 * KiB, True)], ids=["a relay's", "a direct link's"])
    async def test_one_of_its_size_comes_whole_and_one_a_byte_over_does_not(self, most, link):
        sizes = (most, most + 1, 400)

        handled, ids = await read_of([lambda c, i=i, n=n: to_us(c, i, n) for i, n in enumerate(sizes)], link=link)

        assert handled == [ids[0], ids[2]], "the one over is dropped, and what follows still comes"

    @pytest.mark.asyncio
    async def test_a_piece_of_history_is_taken_up_to_24_kib(self):
        keys = Keys.generate()

        def piece(d: str, size: int) -> str:
            def event(content: str) -> str:
                return EventBuilder(Kind(HISTORY), content).tags([Tag.parse(["d", d])]).finalize(keys).as_json()
            return event("x" * (size - len(event(""))))
        stored = [piece("whole", 24 * KiB), piece("over", 24 * KiB + 1)]
        async with scripted_relay(lambda filters: stored if filters[0]["kinds"] == [HISTORY] else []) as (url, _):
            client = made(url)
            await client.start()
            try:
                history = await client.get_stream_history(keys.public_key().to_hex(), ["whole", "over"])
            finally:
                await client.stop()

        assert list(history) == ["whole"]

    @pytest.mark.asyncio
    async def test_a_message_over_25_kib_is_dropped_however_small_its_event(self):
        handled, ids = await read_of([lambda c: " " * (25 * KiB) + to_us(c, 0),
                                      lambda c: " " * (23 * KiB) + to_us(c, 1)])

        assert handled == [ids[1]]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind, link", [(34602, False), (3, True)],
                             ids=["ours", "a contact list, which the library gives 10,000"])
    async def test_one_of_64_tags_comes_and_one_of_65_does_not(self, kind, link):
        handled, ids = await read_of(
            [lambda c, i=i, n=n: to_us(c, i, tagged=n, kind=kind) for i, n in enumerate((64, 65, 2))], link=link)

        assert handled == [ids[0], ids[2]]


class TestWhatWasAskedFor:
    """A relay's client takes an event only where it answers a request of ours and matches its filter."""

    @staticmethod
    def unasked(c: SatoriNostr) -> list:
        """Of what a relay sends into the subscription for events addressed to us, the first alone answers it."""
        other = made("ws://127.0.0.1:9")
        return [to_us(c, 0),
                to_us(other, 1),                    # addressed to another
                to_us(c, 2, kind=HISTORY),          # a kind it does not name
                ("never-asked", to_us(c, 3)),       # a request we did not make
                to_us(c, 4)]

    @pytest.mark.asyncio
    async def test_what_answers_no_request_of_ours_is_not_taken(self):
        handled: list = []
        async with scripted_relay(lambda filters: list(sent) if any("#p" in f for f in filters) else []) as (url, _):
            client = made(url)
            sent = self.unasked(client)
            ids = [json.loads(e[1] if isinstance(e, tuple) else e)["id"] for e in sent]

            async def handle(event):
                handled.append(event.id().to_hex())
            client._handle_event = handle
            await client.start()
            try:
                async def the_last_came():
                    return ids[-1] in handled
                await until(the_last_came)
            finally:
                await client.stop()

        assert handled == [ids[0], ids[4]]

    @pytest.mark.asyncio
    async def test_a_follow_replaced_again_and_again_brings_the_newest_alone(self, relay):
        """The relay answers a CLOSE with CLOSED, as some do: that must end no request but the one closed."""
        author = Keys.generate()
        client = SatoriNostr(SatoriNostrConfig(keys=Keys.generate().secret_key().to_hex(), relay_urls=[relay.url]))

        async def follow(name: str):
            value = DatastreamObservation(stream_name=name, timestamp=1, value="v", seq_num=1).to_json()
            stored = EventBuilder(Kind(34601), value).tags([Tag.parse(["d", name])]).finalize(author)
            relay.events.append(json.loads(stored.as_json()))  # sent only to who asks from here on
            await client.set_followed_streams([(author.public_key().to_hex(), name)])

            got = await asyncio.wait_for(client._observation_queue.get(), 10)
            assert got.stream_name == name
            asked = [f for subs in relay._live_subs.values() for f in subs.values() if "#p" not in f[0]]
            assert [f[0].get("#d") for f in asked] == [[name]], "every one replaced is closed"

        await client.start()
        try:
            for name in ("one", "two", "three"):  # the first replaces the follow of all public values
                await follow(name)
            await client.stop()
            await client.start()
            await follow("four")
        finally:
            await client.stop()

    @pytest.mark.asyncio
    async def test_follows_asked_at_once_leave_the_relay_one(self, relay):
        """A neuron's refreshes of what it follows run side by side."""
        author = Keys.generate()
        pubkey = author.public_key().to_hex()
        client = made(relay.url)
        value = DatastreamObservation(stream_name="last", timestamp=1, value="v", seq_num=1).to_json()
        await client.start()
        try:
            await client.set_followed_streams([(pubkey, "first")])
            for n in range(3):
                await asyncio.gather(client.set_followed_streams([(pubkey, f"old{n}")]),
                                     client.set_followed_streams([(pubkey, f"new{n}")]))
            stored = EventBuilder(Kind(34601), value).tags([Tag.parse(["d", "last"])]).finalize(author)
            relay.events.append(json.loads(stored.as_json()))
            await client.set_followed_streams([(pubkey, "last")])
            await asyncio.wait_for(client._observation_queue.get(), 10)  # the relay has taken all we sent before

            asked = [f[0].get("#d") for subs in relay._live_subs.values() for f in subs.values() if "#p" not in f[0]]
            assert asked == [["last"]]
        finally:
            await client.stop()


class TestUnreadInTheLibrary:

    @pytest.mark.asyncio
    @pytest.mark.parametrize("burst, link", [(1000, False), (500, True)],
                             ids=["a relay's: 500 for each of two filters", "a direct link's"])
    async def test_an_honest_connect_burst_comes_whole_with_nobody_reading(self, burst, link):
        handled, ids = await read_of([lambda c, i=i: to_us(c, i) for i in range(burst)],
                                     nobody_reading_until_all_are_in=True, link=link)

        assert handled == ids

    @pytest.mark.asyncio
    @pytest.mark.parametrize("most, link", [(2048, False), (512, True)], ids=["a relay's", "a direct link's"])
    async def test_past_what_its_slots_hold_the_oldest_are_dropped(self, most, link):
        handled, ids = await read_of([lambda c, i=i: to_us(c, i) for i in range(most + 400)],
                                     nobody_reading_until_all_are_in=True, link=link)

        assert most - 4 <= len(handled) <= most  # the end of the stored ones takes a slot too
        assert handled == ids[-len(handled):]

    @pytest.mark.asyncio
    async def test_neither_sort_takes_the_others_idle_client(self):
        async with scripted_relay(lambda filters: []) as (url, _):
            async def client_of(link: bool):
                client = made(url, link=link)
                await client.start()
                used = client._client
                await client.stop()
                return used
            of_a_link = await client_of(True)
            of_a_relay = await client_of(False)

            assert of_a_relay is not of_a_link
            assert await client_of(True) is of_a_link
            assert await client_of(False) is of_a_relay


def announcement(keys: Keys, name: str, at: int = 0) -> str:
    """A stream's announcement; `at` seconds after the first of them."""
    metadata = DatastreamMetadata(
        stream_name=name, nostr_pubkey=keys.public_key().to_hex(), name=name, description="", encrypted=False,
        price_per_obs=0, created_at=1_700_000_000 + at, cadence_seconds=60, tags=[], metadata=None)
    unsigned = EventBuilder(Kind(34600), metadata.to_json()).tags([Tag.parse(["d", name])])
    return unsigned.finalize(keys).as_json()


class TestAFetch:
    """A relay that sends more than a fetch asked of it is not taken at its word: past the limit of a request of one
    filter it is not heard, and past what several ask for the fetch fails."""

    @pytest.mark.asyncio
    async def test_a_page_of_discovery_takes_500_events_at_most(self):
        keys = Keys.generate()
        over = [announcement(keys, f"s{i}") for i in range(501)]
        async with scripted_relay(lambda filters: over if filters[0]["kinds"] == [34600] else []) as (url, _):
            client = made(url)
            await client.start()
            try:
                assert len(await client.discover_datastreams(limit=None)) == 500
            finally:
                await client.stop()

    @pytest.mark.asyncio
    async def test_a_lookup_takes_what_its_names_ask_for_at_most(self):
        """Two publishers, three names: a relay that sends a fourth event."""
        a, b = Keys.generate(), Keys.generate()
        wanted = [(a.public_key().to_hex(), "one"), (a.public_key().to_hex(), "two"),
                  (b.public_key().to_hex(), "three")]
        stored = [announcement(a, "one"), announcement(a, "two"), announcement(b, "three")]
        extra: list = []
        async with scripted_relay(
                lambda filters: stored + extra if filters[0]["kinds"] == [34600] else []) as (url, _):
            client = made(url)
            await client.start()
            try:
                assert set(await client.find_datastreams(wanted)) == set(wanted)
                extra.append(announcement(a, "one", at=1))

                with pytest.raises(NostrSdkError, match="too many"):
                    await client.find_datastreams(wanted)
            finally:
                await client.stop()

    @pytest.mark.asyncio
    async def test_each_of_two_relays_may_send_all_that_was_asked(self):
        keys = Keys.generate()
        me = keys.public_key().to_hex()
        older = [announcement(keys, name) for name in ("one", "two")]
        newer = [announcement(keys, name, at=1) for name in ("one", "two")]
        async with scripted_relay(lambda f: older if f[0]["kinds"] == [34600] else []) as (first, _):
            async with scripted_relay(lambda f: newer if f[0]["kinds"] == [34600] else []) as (second, _):
                client = made(first, second)
                await client.start()
                try:
                    found = await client.find_datastreams([(me, "one"), (me, "two")])
                finally:
                    await client.stop()

        assert set(found) == {(me, "one"), (me, "two")}


class TestWhatWeSend:
    """An event a reader's limits would drop is refused to its sender, whichever call sends it."""

    @pytest.mark.asyncio
    async def test_every_way_of_publishing_refuses_one_no_reader_would_take(self, relay):
        client = made(relay.url)
        recorded: list = []
        client.set_direct_hooks(record=recorded.append)
        await client.start()
        me, long = client.pubkey(), "x" * (25 * KiB)

        def signed(tagged: int, content: str = "") -> dict:
            tags = [Tag.parse(["t", str(n)]) for n in range(tagged)]
            return json.loads(EventBuilder(Kind(25050), content).tags(tags).finalize(Keys.generate()).as_json())
        observation = DatastreamObservation(stream_name="s", timestamp=1, value=long, seq_num=1)
        free = DatastreamMetadata(stream_name="s", nostr_pubkey=me, name="s", description="", encrypted=False,
                                  price_per_obs=0, created_at=1, cadence_seconds=60, tags=[], metadata=None)
        try:
            for send in (lambda: client.publish_observation(observation, free),
                         lambda: client.deliver_observation(observation, me),
                         lambda: client.request_access("s", me, long),
                         lambda: client.publish_event(signed(1, long))):
                with pytest.raises(ValueError, match="bytes, and readers drop one over 8192"):
                    await send()
            with pytest.raises(ValueError, match="bytes, and readers drop one over 24576"):
                await client.publish_stream_history("s", long)
            for send in (lambda: client.publish_relay_list(["wss://r%d.example" % n for n in range(65)]),
                         lambda: client.publish_event(signed(65))):
                with pytest.raises(ValueError, match="65 tags, and readers drop one over 64"):
                    await send()
            assert relay.events == [] and recorded == [], "nothing sent, nor kept for a direct link"

            assert await client.publish_event(signed(64))
            assert await client.publish_relay_list(["wss://r%d.example" % n for n in range(64)])
        finally:
            await client.stop()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind, most", [(25050, 8 * KiB), (HISTORY, 24 * KiB)], ids=["any other", "history"])
    async def test_one_of_its_kinds_size_is_sent_and_one_a_byte_over_is_not(self, relay, kind, most):
        client = made(relay.url)
        await client.start()

        def of(size: int) -> dict:
            def event(content: str) -> str:
                return EventBuilder(Kind(kind), content).finalize(keys).as_json()
            keys = Keys.generate()
            # two bytes a character: the limit counts bytes, as the reader's library does
            room = size - len(event(""))
            return json.loads(event("é" * (room // 2) + "x" * (room % 2)))
        try:
            assert await client.publish_event(of(most))
            with pytest.raises(ValueError, match="%d bytes, and readers drop one over %d" % (most + 1, most)):
                await client.publish_event(of(most + 1))
        finally:
            await client.stop()
