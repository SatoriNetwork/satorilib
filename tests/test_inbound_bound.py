"""What a process holds of the events nobody has read yet: all its queues
together a share of its memory at most (8 MiB here), the newest. Fed through the
client's own event handling, and what is held is measured in memory (getsizeof),
not by the queue's own weighing."""
import asyncio
import collections
import gc
import io
import itertools
import json
import logging
import sys
import threading

import pytest
from nostr_sdk import EventBuilder, Keys, Kind, Tag

from satorilib.satori_nostr import SatoriNostr, SatoriNostrConfig
from satorilib.satori_nostr import client as client_module
from satorilib.satori_nostr.encryption import encrypt_json

MOST = 8 * 1024 * 1024
KINDS = ("observation", "payment", "subscription", "access_request")
GiB, MiB = 1024 ** 3, 1024 ** 2


@pytest.fixture(autouse=True)
def budget(monkeypatch):
    """A budget of 8 MiB, and no queue of an earlier test counted in it."""
    monkeypatch.setattr(client_module, "QUEUE_BYTE_BUDGET", MOST)
    monkeypatch.setattr(client_module, "_unread", type(client_module._unread)())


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


def on_its_own_thread(run) -> None:
    """`run()`, a coroutine, on a new thread with its own loop, as start.py's
    publishNowSync runs one."""
    failed = []

    def thread():
        try:
            asyncio.run(run())
        except BaseException as e:
            failed.append(e)
    t = threading.Thread(target=thread)
    t.start()
    t.join(30)
    assert not t.is_alive() and not failed, failed


def numbers(queue) -> list:
    return [number(x) for x in drain(queue)]


def warnings(caplog) -> list:
    return [r.getMessage() for r in caplog.records
            if r.name == client_module.__name__ and r.levelno == logging.WARNING]


class TestTheBudget:

    @pytest.mark.parametrize("machine, v2, v1, budget", [
        (32 * GiB, "max\n", None, GiB),                     # no limit: the machine's
        (32 * GiB, f"{4 * GiB}\n", None, 128 * MiB),        # a container, cgroup v2
        (32 * GiB, None, f"{2 * GiB}\n", 64 * MiB),         # cgroup v1
        (32 * GiB, None, "9223372036854771712\n", GiB),     # v1's way to say no limit
        (4 * GiB, f"{16 * GiB}\n", None, 128 * MiB),        # a limit over the machine
        (None, f"{4 * GiB}\n", None, 128 * MiB),            # the machine unreadable
        (512 * MiB, None, None, 32 * MiB),                  # never under 32 MiB
        (None, None, None, 32 * MiB),                       # nothing to read
    ])
    def test_a_32nd_of_what_the_process_may_use(self, monkeypatch, machine, v2, v1, budget):
        files = {"/sys/fs/cgroup/memory.max": v2,
                 "/sys/fs/cgroup/memory/memory.limit_in_bytes": v1}

        def read(path):
            if files[path] is None:
                raise FileNotFoundError(path)
            return io.StringIO(files[path])

        def sysconf(name):
            if machine is None:
                raise ValueError(name)
            return {"SC_PAGE_SIZE": 4096, "SC_PHYS_PAGES": machine // 4096}[name]
        monkeypatch.setattr(client_module, "open", read, raising=False)
        monkeypatch.setattr(client_module.os, "sysconf", sysconf, raising=False)

        assert client_module._queue_budget() == budget

    def test_it_is_read_once_when_the_module_is(self, monkeypatch):
        monkeypatch.undo()  # the real one
        assert client_module.QUEUE_BYTE_BUDGET == client_module._queue_budget()


class TestTogether:

    @pytest.mark.asyncio
    async def test_every_client_and_kind_together_hold_the_budget_at_most(self):
        clients = [make_client(), make_client()]
        for client in clients:
            for kind in KINDS:
                await feed(client, events(client, kind, 60, "x" * 40_000))

        held = [drain(getattr(c, f"_{kind}_queue")) for c in clients for kind in KINDS]

        assert memory(held, set()) <= MOST
        assert all(held), "each has its newest still"

    @pytest.mark.asyncio
    async def test_a_flooded_queue_costs_itself_not_an_honest_one(self):
        flooded, honest = make_client(), make_client()
        await feed(honest, events(honest, "payment", 100, "x" * 1000))
        await feed(flooded, events(flooded, "observation", 100, "x" * 1000))

        await feed(flooded, events(flooded, "subscription", 300, "x" * 40_000))

        assert numbers(honest._payment_queue) == list(range(100))
        assert numbers(flooded._observation_queue) == list(range(100))
        assert honest.get_statistics()["payments_dropped"] == 0
        assert flooded.get_statistics()["subscriptions_dropped"] > 0

    @pytest.mark.asyncio
    async def test_the_one_holding_the_most_gives_up_its_oldest(self, caplog):
        first, second = make_client(), make_client()
        await feed(first, events(first, "payment", 35, "x" * 40_000))
        assert first.get_statistics()["payments_dropped"] == 0
        warned = len(warnings(caplog))

        await feed(second, events(second, "observation", 200, "x" * 40_000))

        a, b = numbers(first._payment_queue), numbers(second._observation_queue)
        assert abs(len(a) - len(b)) <= 1, "the two ended sharing it"
        assert a == list(range(35 - len(a), 35))
        assert b == list(range(200 - len(b), 200))
        # what another's put took is counted and told where it was taken from
        assert first.get_statistics()["payments_dropped"] == 35 - len(a) > 0
        assert warned == 0
        assert any("payment queue" in w for w in warnings(caplog))

    @pytest.mark.asyncio
    async def test_a_client_stopped_and_let_go_of_takes_no_share(self, relay_url):
        gone = make_client(relay_url)
        await gone.start()
        await feed(gone, events(gone, "payment", 300, "x" * 40_000))
        full = gone._payment_queue.qsize()
        await gone.stop()
        del gone
        gc.collect()
        client = make_client()

        await feed(client, events(client, "payment", 300, "x" * 40_000))

        assert client._payment_queue.qsize() == full


class TestMoreThanOneThread:

    # A reader's one event, weighing more than half the budget, and another
    # client's, a little less: the second's put drops the first.
    HELD, PUSHING = "x" * 1_200_000, "x" * 1_000_000

    @pytest.mark.asyncio
    async def test_a_get_whose_last_event_another_thread_takes_goes_on_waiting(self):
        reader, other = make_client(), make_client()
        queue = reader._observation_queue
        await feed(reader, events(reader, "observation", 1, self.HELD))
        push = events(other, "observation", 1, self.PUSHING)
        empty, looked = queue.empty, []

        def empty_then_taken():
            was = empty()
            if not was and not looked:
                looked.append(True)  # get() has seen one; before it takes it:
                on_its_own_thread(lambda: feed(other, push))
            return was
        queue.empty = empty_then_taken

        getting = asyncio.ensure_future(queue.get())
        await asyncio.sleep(0.05)
        assert looked and reader.get_statistics()["observations_dropped"] == 1
        assert not getting.done(), "it goes on waiting"
        await feed(reader, events(reader, "observation", 2, "x")[1:])

        assert number(await asyncio.wait_for(getting, 5)) == 1

    @pytest.mark.asyncio
    async def test_a_take_waits_while_another_thread_drops(self):
        """The drop has chosen the queue's one event; its own thread asks for it."""
        reader, other = make_client(), make_client()
        queue = reader._observation_queue
        threads, taken = [], []

        def take():
            try:
                taken.append(number(queue.get_nowait()))
            except asyncio.QueueEmpty:
                taken.append("none")

        class Slow(collections.deque):
            def popleft(self):
                if not threads:
                    threads.append(threading.Thread(target=take))
                    threads[0].start()
                    threads[0].join(0.3)  # still waiting, or it has taken the event
                return super().popleft()
        queue._queue = Slow()
        await feed(reader, events(reader, "observation", 1, self.HELD))

        await feed(other, events(other, "observation", 1, self.PUSHING))
        threads[0].join(5)

        assert taken == ["none"]
        assert queue.qsize() == 0
        assert reader.get_statistics()["observations_dropped"] == 1

    @pytest.mark.asyncio
    async def test_a_warning_due_on_a_thread_that_ended_is_not_waited_for(self, caplog):
        client, other = make_client(), make_client()
        await feed(client, events(client, "payment", 35, "x" * 40_000))
        on_its_own_thread(lambda: feed(other, events(other, "observation", 200, "x" * 40_000)))
        drain(other._observation_queue)
        told = lambda: [w for w in warnings(caplog) if "payment queue" in w]
        assert len(told()) == 1

        await feed(client, events(client, "payment", 100, "x" * 40_000))

        assert len(told()) == 2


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
        """Far more than the budget in all, never the budget unread."""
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
