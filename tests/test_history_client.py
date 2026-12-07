"""A stream's history on a relay (KIND_STREAM_HISTORY): the publisher stores
an index and pieces, and anyone reads them back by author and d tag.

Uses the in-process MiniRelay, capped like strfry's maxFilterLimit.
"""
import asyncio
import json
import math
import time

import pytest
import pytest_asyncio
from nostr_sdk import EventBuilder, Keys, Kind, Tag, Timestamp

from satorilib.satori_nostr import SatoriNostr, SatoriNostrConfig
from satorilib.satori_nostr.models import (
    KIND_DATASTREAM_DATA,
    KIND_STREAM_HISTORY,
    pack_history,
    pack_history_index,
    unpack_history,
    unpack_history_index,
)
from tests.mini_relay import MiniRelay

RELAY_EVENT_LIMIT = 65536       # strfry's maxEventSize on Satori's relays and a neuron's own


@pytest_asyncio.fixture
async def capped_relay():
    relay = MiniRelay(max_limit=500)
    await relay.start()
    yield relay
    await relay.stop()


async def started(relay_url: str, keys: Keys | None = None) -> SatoriNostr:
    keys = keys or Keys.generate()
    client = SatoriNostr(SatoriNostrConfig(
        keys=keys.secret_key().to_hex(), relay_urls=[relay_url]))
    await client.start()
    return client


def stored(keys: Keys, d: str, content: str, created_at: int, kind: int = KIND_STREAM_HISTORY) -> dict:
    builder = (EventBuilder(Kind(kind), content)
               .tags([Tag.parse(["d", d])])
               .custom_created_at(Timestamp.from_secs(created_at)))
    return json.loads(builder.finalize(keys).as_json())


def hourly(count: int, start: int = 1790000000) -> list:
    """Rows as central has them: a time with a fraction, a price with many digits."""
    return [(start + 3600 * i + 1.123456, 46611.003333333334 + i * 0.0101) for i in range(count)]


class TestPacking:

    def test_rows_come_back_as_they_went(self):
        rows = hourly(500)
        assert unpack_history(pack_history(rows)) == rows

    def test_no_rows(self):
        assert unpack_history(pack_history([])) == []

    def test_what_is_not_a_piece_gives_no_rows(self):
        assert unpack_history('') == []
        assert unpack_history('not base64 !') == []
        assert unpack_history(json.dumps([[1, 2]])) == []
        assert unpack_history(pack_history([(1, 2)])[:-6]) == []

    def test_a_row_that_is_not_two_finite_numbers_gives_no_rows(self):
        import base64, zlib
        pack = lambda rows: base64.b64encode(zlib.compress(json.dumps(rows).encode())).decode()
        assert unpack_history(pack([[1, 2], [3]])) == []
        assert unpack_history(pack([[1, 'x']])) == []
        assert unpack_history(pack({'a': 1})) == []
        assert unpack_history(pack_history([(1.0, math.inf)])) == []
        assert unpack_history(pack_history([(1.0, math.nan)])) == []

    def test_a_piece_that_unpacks_too_large_is_not_read(self):
        import base64, zlib
        huge = base64.b64encode(zlib.compress(b' ' * (5 * 1024 * 1024) + b'[]')).decode()
        assert len(huge) < RELAY_EVENT_LIMIT
        assert unpack_history(huge) == []

    @pytest.mark.parametrize('count', [500, 1000])
    def test_a_window_of_rows_fits_in_one_relay_event(self, count):
        packed = pack_history(hourly(count))
        print(f'{count} rows: {len(json.dumps(hourly(count)))} bytes plain, {len(packed)} packed')
        assert len(packed) < 60000 < RELAY_EVENT_LIMIT

    def test_the_index(self):
        counts = {'btc:1800000:994': 500, 'btc:1800000:995': 37}
        assert unpack_history_index(pack_history_index(counts)) == counts
        assert unpack_history_index('') == {}
        assert unpack_history_index('[1, 2]') == {}
        assert unpack_history_index('{"a": "x"}') == {}


class TestOnARelay:

    @pytest.mark.asyncio
    async def test_published_history_is_read_back(self, relay):
        keys = Keys.generate()
        author = keys.public_key().to_hex()
        rows = hourly(500)
        publisher = await started(relay.url, keys)
        reader = await started(relay.url)
        try:
            assert await publisher.publish_stream_history('btc:1800000:994', pack_history(rows))
            assert await publisher.publish_stream_history('btc', pack_history_index({'btc:1800000:994': 500}))
            got = await reader.get_stream_history(author, ['btc', 'btc:1800000:994', 'btc:1800000:995'])
        finally:
            await publisher.stop()
            await reader.stop()
        assert set(got) == {'btc', 'btc:1800000:994'}       # the piece no one published is just not there
        assert unpack_history_index(got['btc']) == {'btc:1800000:994': 500}
        assert unpack_history(got['btc:1800000:994']) == rows
        assert {e['kind'] for e in relay.events if e['pubkey'] == author} == {KIND_STREAM_HISTORY}

    @pytest.mark.asyncio
    async def test_a_piece_published_again_replaces_the_one_before(self, relay):
        keys = Keys.generate()
        publisher = await started(relay.url, keys)
        try:
            await publisher.publish_stream_history('btc:1800000:995', pack_history(hourly(3)))
            await publisher.publish_stream_history('btc:1800000:995', pack_history(hourly(4)))
            got = await publisher.get_stream_history(keys.public_key().to_hex(), ['btc:1800000:995'])
        finally:
            await publisher.stop()
        assert len(unpack_history(got['btc:1800000:995'])) == 4
        assert len([e for e in relay.events if e['kind'] == KIND_STREAM_HISTORY]) == 1

    @pytest.mark.asyncio
    async def test_nothing_is_published_with_no_relay(self):
        relay = MiniRelay()
        await relay.start()
        url = relay.url
        publisher = await started(url)
        await relay.stop()
        try:
            assert await publisher.publish_stream_history('btc', pack_history_index({})) is None
        finally:
            await publisher.stop()

    @pytest.mark.asyncio
    async def test_five_hundred_names_in_one_request(self, capped_relay):
        keys = Keys.generate()
        now = int(time.time())
        ds = [f'stream{i}' for i in range(500)]
        capped_relay.events.extend(
            stored(keys, d, pack_history_index({f'{d}:1800000:1': i}), now - 5) for i, d in enumerate(ds))
        reader = await started(capped_relay.url)
        for _ in range(100):                    # the client's own requests at its start land first
            if capped_relay.req_count >= 2:
                break
            await asyncio.sleep(0.02)
        try:
            before = capped_relay.req_count
            got = await reader.get_stream_history(keys.public_key().to_hex(), ds)
            requests = capped_relay.req_count - before
        finally:
            await reader.stop()
        assert set(got) == set(ds)
        assert unpack_history_index(got['stream7']) == {'stream7:1800000:1': 7}
        assert requests == 1

    @pytest.mark.asyncio
    async def test_another_authors_and_another_kinds_events_are_not_history(self, relay):
        publisher, other = Keys.generate(), Keys.generate()
        now = int(time.time())
        relay.events.append(stored(other, 'btc', pack_history_index({'x': 1}), now - 5))
        relay.events.append(stored(publisher, 'btc', '{"value": 1}', now - 5, kind=KIND_DATASTREAM_DATA))
        reader = await started(relay.url)
        try:
            got = await reader.get_stream_history(publisher.public_key().to_hex(), ['btc'])
        finally:
            await reader.stop()
        assert got == {}

    @pytest.mark.asyncio
    async def test_an_event_the_author_did_not_sign_is_left_out(self, relay):
        """A relay (or whoever passed the event on) cannot change a piece:
        the content of a forged event never comes back as the publisher's."""
        keys = Keys.generate()
        now = int(time.time())
        true = stored(keys, 'btc:1800000:994', pack_history(hourly(5)), now - 5)
        forged = dict(stored(keys, 'btc:1800000:995', pack_history(hourly(5)), now - 5),
                      content=pack_history([(1.0, 999.0)]))
        relay.events.extend([true, forged])
        reader = await started(relay.url)
        try:
            raw = await reader._fetch_latest_by_coordinate(
                KIND_STREAM_HISTORY, [(keys.public_key().to_hex(), d) for d in ('btc:1800000:994', 'btc:1800000:995')])
            print('the library itself dropped the forged event:', len(raw) == 1)
            got = await reader.get_stream_history(
                keys.public_key().to_hex(), ['btc:1800000:994', 'btc:1800000:995'])
        finally:
            await reader.stop()
        assert set(got) == {'btc:1800000:994'}
