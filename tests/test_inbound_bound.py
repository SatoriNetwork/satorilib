"""What a client holds of the events nobody has read yet: of each kind 8 MiB at
most, the newest. Fed through the client's own event handling, and what is held
is measured in memory (getsizeof), not by the queue's own weighing."""
import asyncio
import itertools
import json
import logging
import sys

import pytest
from nostr_sdk import EventBuilder, Keys, Kind, Tag

from satorilib.satori_nostr import SatoriNostr, SatoriNostrConfig
from satorilib.satori_nostr import client as client_module
from satorilib.satori_nostr.encryption import encrypt_json

MOST = 8 * 1024 * 1024
KINDS = ("observation", "payment", "subscription", "access_request")


def make_client(url: str = "ws://127.0.0.1:9") -> SatoriNostr:
    return SatoriNostr(SatoriNostrConfig(
        keys=Keys.generate().secret_key().to_hex(), relay_urls=[url]))


def event(client: SatoriNostr, kind: str, i: int, big, sender: Keys):
    """Event number `i` of a kind, to `client`, carrying `big`."""
    me, them = client.pubkey(), sender.public_key().to_hex()
    number, body = {
        "observation": (34601, {
            "stream_name": "s", "timestamp": 1, "value": big, "seq_num": i}),
        "payment": (34603, {
            "from_pubkey": them, "to_pubkey": me, "stream_name": "s",
            "seq_num": i, "amount_sats": 1, "timestamp": 1,
            "voucher": {"a": big}}),
        "subscription": (34602, {
            "subscriber_pubkey": them, "stream_name": f"s{i}",
            "nostr_pubkey": me, "timestamp": 1, "payment_channel": {"a": big}}),
        "access_request": (34609, {
            "stream_name": f"s{i}", "requester_pubkey": them,
            "producer_pubkey": me, "message": big, "timestamp": 1}),
    }[kind]
    content = json.dumps(body, separators=(",", ":"))
    if kind in ("payment", "access_request"):
        content = encrypt_json(content, Keys.parse(client.config.keys).public_key(), sender)
    tags = [Tag.parse(["p", me]), Tag.parse(["d", f"{number}-{i}"])]
    return EventBuilder(Kind(number), content).tags(tags).finalize(sender)


def events(client, kind, count, big, sender=None) -> list:
    sender = sender or Keys.generate()
    return [event(client, kind, i, big, sender) for i in range(count)]


async def feed(client, many) -> None:
    async def run():
        for e in many:
            await client._handle_event(e)
    await asyncio.wait_for(run(), 30)  # nothing that takes an event may wait


def number(item) -> int:
    if hasattr(item, "observation"):
        return item.observation.seq_num
    if hasattr(item, "payment"):
        return item.payment.seq_num
    part = getattr(item, "subscription", None) or item.access_request
    return int(part.stream_name[1:])


def drain(queue) -> list:
    out = []
    while not queue.empty():
        out.append(queue.get_nowait())
    return out


def memory(o, seen: set) -> int:
    if id(o) in seen:
        return 0
    seen.add(id(o))
    n = sys.getsizeof(o)
    if isinstance(o, dict):
        n += sum(memory(k, seen) + memory(v, seen) for k, v in o.items())
    elif isinstance(o, (list, tuple)):
        n += sum(memory(x, seen) for x in o)
    elif hasattr(o, "__dict__"):
        n += memory(o.__dict__, seen)
    return n


def nested_dicts() -> list:
    """Dicts of one key inside one another, every key its own non-Latin character."""
    keys = map(chr, itertools.count(0x100))

    def chain():
        value = 0
        for _ in range(100):
            value = {next(keys): value}
        return value
    return [chain() for _ in range(20)]


def warnings(caplog) -> list:
    return [r.getMessage() for r in caplog.records
            if r.name == client_module.__name__ and r.levelno == logging.WARNING]


class TestUnread:

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", KINDS)
    async def test_of_each_kind_the_newest_8_mib_at_most_are_held(self, kind):
        client = make_client()
        await feed(client, events(client, kind, 300, "x" * 40_000))

        held = drain(getattr(client, f"_{kind}_queue"))

        assert memory(held, set()) <= MOST
        assert held, "the newest are still there to read"
        assert [number(x) for x in held] == list(range(300 - len(held), 300))

    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", [[[]] * 20_000, nested_dicts()],
                             ids=["lists", "dicts"])
    async def test_a_value_of_many_small_objects_counts_for_what_it_holds(self, value):
        client = make_client()
        await feed(client, events(client, "observation", 40, value))

        held = drain(client._observation_queue)

        assert memory(held, set()) <= MOST
        assert held and number(held[-1]) == 39

    @pytest.mark.asyncio
    async def test_one_that_alone_passes_the_bound_is_not_kept(self):
        client = make_client()
        sender = Keys.generate()
        reader = asyncio.ensure_future(client._observation_queue.get())
        await asyncio.sleep(0)
        await feed(client, [event(client, "observation", 0, [[]] * 90_000, sender)])
        await asyncio.sleep(0.05)
        assert not reader.done(), "a waiting reader goes on waiting"

        await feed(client, [event(client, "observation", i, big, sender)
                            for i, big in ((1, "a"), (2, [[]] * 90_000), (3, "b"))])

        assert number(await asyncio.wait_for(reader, 5)) == 1
        assert [number(x) for x in drain(client._observation_queue)] == [3]

    @pytest.mark.asyncio
    async def test_ordinary_values_waiting_are_all_held(self):
        client = make_client()
        await feed(client, events(client, "observation", 1000, {"temp": 21.5, "hum": 40}))

        assert [number(x) for x in drain(client._observation_queue)] == list(range(1000))


class TestAReader:

    @pytest.mark.asyncio
    async def test_it_sees_every_one_in_order(self, caplog):
        """Far more than 8 MiB in all, never 8 MiB unread."""
        client = make_client()
        client._running = True
        many = events(client, "observation", 200, "x" * 40_000)
        reading = client.observations()
        got = []
        for start in range(0, 200, 20):
            await feed(client, many[start:start + 20])
            for _ in range(20):
                got.append(number(await asyncio.wait_for(anext(reading), 5)))

        assert got == list(range(200))
        assert warnings(caplog) == []


class TestDropsAreTold:

    @pytest.mark.asyncio
    async def test_statistics_count_them_by_kind(self):
        client = make_client()
        await feed(client, events(client, "payment", 300, "x" * 40_000))
        kept = client._payment_queue.qsize()

        stats = client.get_statistics()

        assert stats["payments_received"] == 300
        assert stats["payments_dropped"] == 300 - kept > 0
        assert stats["observations_dropped"] == 0
        assert stats["subscriptions_dropped"] == 0
        assert stats["access_requests_dropped"] == 0

    @pytest.mark.asyncio
    async def test_a_warning_when_it_begins_then_one_an_interval(self, caplog, monkeypatch):
        monkeypatch.setattr(client_module, "DROP_WARN_EVERY", 1.0)
        client = make_client()
        many = events(client, "observation", 300, "x" * 40_000)
        dropped = lambda: client.get_statistics()["observations_dropped"]

        await feed(client, many[:100])
        began = dropped()
        assert began > 1
        first = warnings(caplog)
        assert len(first) == 1, "not a line an event"
        assert "observation" in first[0] and "dropped 1 " in first[0]

        await asyncio.sleep(1.3)
        assert len(warnings(caplog)) == 2
        assert f"dropped {began - 1} " in warnings(caplog)[1]

        await asyncio.sleep(1.3)  # nothing more dropped: nothing more said
        assert len(warnings(caplog)) == 2

        await feed(client, many[100:200])  # it begins again
        assert len(warnings(caplog)) == 3
        assert "dropped 1 " in warnings(caplog)[2]

    @pytest.mark.asyncio
    async def test_one_too_big_is_not_said_to_be_a_full_queue(self, caplog):
        client = make_client()
        await feed(client, events(client, "observation", 1, [[]] * 90_000))

        assert client._observation_queue.empty()
        [line] = warnings(caplog)
        assert "dropped 1 it could not hold" in line and "full" not in line

    @pytest.mark.asyncio
    async def test_one_repr_cannot_walk_is_counted_and_told(self, caplog, monkeypatch):
        """Nested deeper than repr() goes: how deep that is varies by Python."""
        def too_deep(self):
            raise RecursionError
        monkeypatch.setattr(client_module.InboundAccessRequest, "__repr__", too_deep)
        client = make_client()

        await feed(client, events(client, "access_request", 1, "hi"))

        assert client._access_request_queue.empty()
        assert client.get_statistics()["access_requests_dropped"] == 1
        assert "access_request" in warnings(caplog)[0]

    @pytest.mark.asyncio
    async def test_stop_says_what_no_line_has_yet(self, relay_url, caplog):
        client = make_client(relay_url)
        await client.start()
        await feed(client, events(client, "observation", 100, "x" * 40_000))
        dropped = client.get_statistics()["observations_dropped"]

        await client.stop()

        assert len(warnings(caplog)) == 2
        assert f"dropped {dropped - 1} " in warnings(caplog)[1]
