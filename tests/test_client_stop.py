"""A SatoriNostr that stops gives its nostr-sdk Client back to the pool; it never lets go of one.

`Client()` takes ~6 MB of Rust-side tables (the channel buffers of its relay pool). A Client that is let go of is, some
of the time, never freed by nostr-sdk: ~6.17 MB left behind for good, with no Python object holding it. How often depends
on the CPU the box has to spare (measured with one process pinned to one CPU, a bare Client against this suite's relay:
65 in 100 cycles; unloaded, 1 to 3 in 100). Everything we tried to make the drop safe (a pause after disconnect, polling
for the relays' end, closing the subscriptions first, shutdown, remove_all_relays) left a leak (10 to 70 in 100), except
never dropping the Client: one long-lived Client, add_relay, connect, subscribe, disconnect or remove, again and again,
leaked 0 in 60.

So stop() ends what start() began and puts its Client in the module's pool of idle Clients (client._idle_clients), and
start() takes one from there or makes a new one. The first test is the measure (live heap bytes over start/stop cycles,
the process on one CPU); the others pin the pool: a Client that was reused delivers, a start() that fails gives its
Client back, and two running SatoriNostr never hold the same one.
"""
import asyncio
import contextlib
import ctypes
import gc
import os
import time

import pytest
from nostr_sdk import Keys

from satorilib.satori_nostr import (
    DatastreamMetadata, DatastreamObservation, SatoriNostr, SatoriNostrConfig)
from satorilib.satori_nostr import client as client_module

CLIENT_BYTES = 6_170_000  # what one leaked nostr-sdk Client holds (6168 to 6226 KB measured)


def live_bytes() -> int:
    """Bytes malloc has handed out and not had back, after Python's garbage and malloc's free memory are returned: the
    heap's (uordblks) and the blocks it mmapped (hblkhd). Both: a block of a size above the mmap threshold stays mmapped
    for as long as nobody frees it, and moves onto the heap only after one has been freed, so a Client that is held for
    ever (a pool that never gives one back, or never reuses one) is in hblkhd and not in uordblks."""
    class Mallinfo2(ctypes.Structure):
        _fields_ = [(name, ctypes.c_size_t) for name in (
            'arena ordblks smblks hblks hblkhd usmblks fsmblks uordblks fordblks keepcost').split()]
    libc = ctypes.CDLL('libc.so.6')
    if not hasattr(libc, 'mallinfo2'):
        pytest.skip('glibc without mallinfo2')
    libc.mallinfo2.restype = Mallinfo2
    gc.collect()
    libc.malloc_trim(0)
    info = libc.mallinfo2()
    return info.uordblks + info.hblkhd


@contextlib.contextmanager
def one_cpu():
    """Every thread of this process on one CPU for the block: nostr-sdk's tasks and ours then fight for it as they do on
    a box under load, which is what brings the leak out in a few cycles."""
    if not hasattr(os, 'sched_setaffinity') or not os.path.isdir('/proc/self/task'):
        pytest.skip('no CPU affinity here')
    original = os.sched_getaffinity(0)
    cpu = max(original)

    def pin(cpus):
        for tid in map(int, os.listdir('/proc/self/task')):
            try:
                os.sched_setaffinity(tid, cpus)
            except OSError:
                pass  # the thread ended
    pin({cpu})
    try:
        yield
    finally:
        pin(original)


def config(url: str, keys: Keys | None = None, **more) -> SatoriNostrConfig:
    keys = keys or Keys.generate()
    return SatoriNostrConfig(keys=keys.secret_key().to_hex(), relay_urls=[url], **more)


@pytest.fixture
def pool(monkeypatch):
    """The pool of the test alone (empty at first); what is in it at the end goes back to the pool of the process, so no
    Client is let go of."""
    outer = client_module._idle_clients
    mine: list = []
    monkeypatch.setattr(client_module, '_idle_clients', mine)
    yield mine
    monkeypatch.setattr(client_module, '_idle_clients', outer)
    outer.extend(mine)


@pytest.mark.asyncio
async def test_start_stop_cycles_do_not_leak_clients(relay):
    """30 start() then stop() in a row on one CPU: the live bytes grow by less than 4 Clients' worth. On the fix 2 to 3 MB
    (0.3 to 0.4 Clients). Red both ways the pool can fail: stop() drops its Client instead of pooling it (a Client in two
    is left behind: 70 to 100 MB, 11 to 16 Clients), and start() never takes from the pool while stop() still fills it
    (30 Clients held, 188 MB)."""
    cycles = 30
    for _ in range(2):  # the first ones take the runtime's own, once
        c = SatoriNostr(config(relay.url, follow_public=False))
        await c.start()
        await c.stop()
        del c
    before = live_bytes()
    with one_cpu():
        for _ in range(cycles):
            c = SatoriNostr(config(relay.url, follow_public=False))
            await c.start()
            await c.stop()
            del c
    grew = live_bytes() - before
    assert grew < 4 * CLIENT_BYTES, \
        '%.1f MB left behind over %d cycles: %.1f Clients' % (grew / 1e6, cycles, grew / CLIENT_BYTES)


@pytest.mark.asyncio
async def test_a_reused_client_delivers_an_event_it_delivered_before(relay, pool):
    """A Client keeps the events it has seen and does not deliver one twice. The pool wipes it, so the SatoriNostr that
    takes it is told what the relay holds, the event the last one was told included."""
    provider_keys = Keys.generate()
    provider = SatoriNostr(config(relay.url, provider_keys))
    await provider.start()
    metadata = DatastreamMetadata(
        stream_name='reused', nostr_pubkey=provider_keys.public_key().to_hex(), name='Reused', description='',
        encrypted=False, price_per_obs=0, created_at=int(time.time()), cadence_seconds=60, tags=[], metadata=None)
    await provider.publish_observation(
        DatastreamObservation(stream_name='reused', timestamp=int(time.time()), value={'x': 1}, seq_num=1), metadata)
    await provider.stop()

    async def first_observation(reader):
        async def get():
            async for inbound in reader.observations():
                return inbound
        return await asyncio.wait_for(get(), timeout=5)

    first = SatoriNostr(config(relay.url))
    await first.start()
    client = first._client
    got = await first_observation(first)
    await first.stop()
    assert got.observation.value == {'x': 1}
    assert client in pool

    second = SatoriNostr(config(relay.url))
    await second.start()
    try:
        assert second._client is client, 'the idle Client was not taken'
        again = await first_observation(second)
        assert again.observation.value == {'x': 1}
    finally:
        await second.stop()


@pytest.mark.asyncio
async def test_a_start_that_fails_gives_its_client_back(relay, pool, monkeypatch):
    """start() raised half way (here at the subscription): the Client it had is not dropped connected, as it was when
    stop() refused ('not running') and the caller could not end it. start() ends what it began and the Client goes back
    to the pool, then the error."""
    held = []
    working = SatoriNostr._subscribe_defaults

    async def refuse(self):
        held.append(self._client)
        raise ConnectionError('the relay refused')
    monkeypatch.setattr(SatoriNostr, '_subscribe_defaults', refuse)

    c = SatoriNostr(config(relay.url))
    with pytest.raises(ConnectionError, match='the relay refused'):
        await c.start()
    assert len(held) == 1
    assert pool == [held[0]], 'the Client of the failed start() is not in the pool'
    assert c._client is None and not c.is_running()
    with pytest.raises(RuntimeError, match='not running'):
        await c.stop()

    monkeypatch.setattr(SatoriNostr, '_subscribe_defaults', working)  # the next start() works, with that very Client
    d = SatoriNostr(config(relay.url))
    await d.start()
    try:
        assert d._client is held[0]
        assert pool == []
    finally:
        await d.stop()


@pytest.mark.asyncio
async def test_two_running_satori_nostr_never_hold_the_same_client(relay, pool):
    """A Client is in the pool only while no SatoriNostr has it: of three running at once, each holds its own, and when
    they stop all three are in the pool, once each. The next three take those three."""
    running = [SatoriNostr(config(relay.url, follow_public=False)) for _ in range(3)]
    for c in running:
        await c.start()
    clients = [c._client for c in running]
    assert len({id(x) for x in clients}) == 3
    assert pool == []
    # a SatoriNostr that stops no longer holds its Client, and a stopped one's is not seen by a running one
    await running[0].stop()
    assert running[0]._client is None
    assert pool == [clients[0]]
    assert running[1]._client is clients[1] and running[2]._client is clients[2]
    for c in running[1:]:
        await c.stop()
    assert sorted(map(id, pool)) == sorted(map(id, clients))

    again = [SatoriNostr(config(relay.url, follow_public=False)) for _ in range(3)]
    for c in again:
        await c.start()
    try:
        assert sorted(id(c._client) for c in again) == sorted(map(id, clients))
        assert pool == []
    finally:
        for c in again:
            await c.stop()
