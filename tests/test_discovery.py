"""Relay-friendly discovery: pagination past relay limits, targeted and
batched queries, and scoped live subscriptions.

Uses a MiniRelay with max_limit=500 to mimic strfry's maxFilterLimit.
"""
import asyncio
import importlib.util
import json
import os
import sqlite3
import sys
import time
import tracemalloc

import pytest
import pytest_asyncio
from nostr_sdk import EventBuilder, Keys, Kind, Tag, Timestamp

from satorilib import satori_nostr
from satorilib.satori_nostr import (
    DiscoveryCut,
    SatoriNostr,
    SatoriNostrConfig,
)
from satorilib.satori_nostr import client as client_module
from satorilib.satori_nostr import models
from satorilib.satori_nostr.models import (
    KIND_DATASTREAM_ANNOUNCE,
    LISTING_DEPTH_LIMIT,
    DatastreamMetadata,
)
from tests.mini_relay import MiniRelay


@pytest_asyncio.fixture
async def capped_relay():
    relay = MiniRelay(max_limit=500)
    await relay.start()
    yield relay
    await relay.stop()


def signed_event(keys: Keys, kind: int, content: str, tags: list[list[str]],
                 created_at: int) -> dict:
    builder = (EventBuilder(Kind(kind), content)
               .tags([Tag.parse(t) for t in tags])
               .custom_created_at(Timestamp.from_secs(created_at)))
    return json.loads(builder.finalize(keys).as_json())


def announcement(keys: Keys, stream_name: str, created_at: int,
                 deleted: bool = False, description: str = "") -> dict:
    meta = DatastreamMetadata(
        stream_name=stream_name,
        nostr_pubkey=keys.public_key().to_hex(),
        name=stream_name,
        description=description,
        encrypted=False,
        price_per_obs=0,
        created_at=created_at,
        cadence_seconds=60,
        tags=[],
        metadata=None,
    )
    tags = [["d", stream_name], ["satori", "datastream"]]
    if deleted:
        tags.append(["status", "deleted"])
    return signed_event(
        keys, KIND_DATASTREAM_ANNOUNCE, meta.to_json(), tags, created_at)


async def started_client(relay_url: str, relay: MiniRelay | None = None,
                         keys: Keys | None = None) -> SatoriNostr:
    keys = keys or Keys.generate()
    client = SatoriNostr(SatoriNostrConfig(
        keys=keys.secret_key().to_hex(), relay_urls=[relay_url]))
    before = relay.req_count if relay else 0
    await client.start()
    if relay:
        # Let the client's two default REQs land so tests can count ours.
        for _ in range(100):
            if relay.req_count >= before + 2:
                break
            await asyncio.sleep(0.02)
    return client


class TestDiscoverPagination:

    @pytest.mark.asyncio
    async def test_returns_more_than_relay_limit(self, capped_relay):
        keys = Keys.generate()
        now = int(time.time())
        # 1200 streams, several sharing each second to exercise the
        # inclusive `until` boundary.
        for i in range(1200):
            capped_relay.events.append(
                announcement(keys, f"s{i}", now - 2000 + i // 3))

        client = await started_client(capped_relay.url)
        try:
            streams = await client.discover_datastreams(limit=None)
        finally:
            await client.stop()

        assert len({s.stream_name for s in streams}) == 1200
        assert len(streams) == 1200

    @pytest.mark.asyncio
    async def test_limit_caps_total(self, capped_relay):
        keys = Keys.generate()
        now = int(time.time())
        for i in range(700):
            capped_relay.events.append(announcement(keys, f"s{i}", now - i))

        client = await started_client(capped_relay.url)
        try:
            streams = await client.discover_datastreams(limit=600)
        finally:
            await client.stop()

        assert len(streams) == 600

    @pytest.mark.asyncio
    async def test_newest_version_wins_and_tombstones_skipped(
            self, capped_relay):
        keys = Keys.generate()
        now = int(time.time())
        # Relay kept an old and a new version of the same coordinate.
        capped_relay.events.append(announcement(keys, "live", now - 100))
        capped_relay.events.append(announcement(keys, "live", now - 10))
        capped_relay.events.append(announcement(keys, "gone", now - 100))
        capped_relay.events.append(
            announcement(keys, "gone", now - 10, deleted=True))

        client = await started_client(capped_relay.url)
        try:
            streams = await client.discover_datastreams(limit=None)
        finally:
            await client.stop()

        assert [s.stream_name for s in streams] == ["live"]
        assert streams[0].created_at == now - 10

    @pytest.mark.asyncio
    async def test_a_listing_that_names_another_publisher_or_stream_is_left_out(
            self, capped_relay):
        """The content is only what its author typed. A forger signs with
        their own key a listing that names the real publisher (with their
        own price) or files it under another stream's name."""
        honest, forger = Keys.generate(), Keys.generate()
        now = int(time.time())
        capped_relay.events.append(announcement(honest, "gold", now - 50))
        # the real publisher's name inside, the forger's signature outside
        forged = json.loads(announcement(honest, "gold", now - 5)["content"])
        forged["price_per_obs"] = 999
        capped_relay.events.append(signed_event(
            forger, KIND_DATASTREAM_ANNOUNCE, json.dumps(forged),
            [["d", "gold"], ["satori", "datastream"]], now - 5))
        # the forger's own key inside, but filed under another name
        other = json.loads(announcement(forger, "silver", now - 4)["content"])
        capped_relay.events.append(signed_event(
            forger, KIND_DATASTREAM_ANNOUNCE, json.dumps(other),
            [["d", "copper"], ["satori", "datastream"]], now - 4))

        client = await started_client(capped_relay.url)
        try:
            streams = await client.discover_datastreams(limit=None)
        finally:
            await client.stop()

        assert [(s.stream_name, s.nostr_pubkey, s.price_per_obs) for s in streams] == [
            ("gold", honest.public_key().to_hex(), 0)]


def observation(keys: Keys, stream_name: str, created_at: int,
                value: str = "1") -> dict:
    from satorilib.satori_nostr.models import (
        KIND_DATASTREAM_DATA, DatastreamObservation)
    obs = DatastreamObservation(
        stream_name=stream_name, timestamp=created_at, value=value,
        seq_num=created_at)
    return signed_event(
        keys, KIND_DATASTREAM_DATA, obs.to_json(),
        [["d", stream_name], ["stream", stream_name]], created_at)


class TestDiscoveryBudget:
    """A discovery holds DISCOVERY_BYTE_BUDGET at most: every announcement it
    reads is weighed, a listed one by what is kept of it (_kept_size) and one
    not listed by _weight, and one that would pass the budget raises."""

    @staticmethod
    async def discovers(relay, limit=None):
        client = await started_client(relay.url, relay)
        try:
            before = relay.req_count
            streams = await client.discover_datastreams(limit=limit)
            return streams, relay.req_count - before
        finally:
            await client.stop()

    @staticmethod
    def budget_of(monkeypatch, announcements: int):
        """Room for that many, each weighing 1."""
        monkeypatch.setattr(client_module, "_weight", lambda item: 1)
        monkeypatch.setattr(client_module, "_kept_size", lambda item: 1)
        monkeypatch.setattr(
            client_module, "DISCOVERY_BYTE_BUDGET", announcements)

    @pytest.mark.parametrize("memory, most", [
        (512 << 20, 128 << 20), (2 << 30, 256 << 20)])
    def test_the_budget_is_an_eighth_of_the_memory_128_mib_at_least(
            self, monkeypatch, memory, most):
        """As the module builds it on a machine of that much."""
        monkeypatch.setattr(os, "sysconf", {
            "SC_PAGE_SIZE": 4096, "SC_PHYS_PAGES": memory // 4096}.__getitem__)
        spec = importlib.util.spec_from_file_location(
            "satorilib.satori_nostr.client_as_built", client_module.__file__)
        built = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(built)

        assert built.DISCOVERY_BYTE_BUDGET == most

    @pytest.mark.asyncio
    async def test_one_past_the_budget_raises_with_what_it_listed(
            self, capped_relay, monkeypatch):
        """The newest are listed, and it asks for no more pages."""
        self.budget_of(monkeypatch, 1200)
        keys = Keys.generate()
        now = int(time.time())
        for i in range(1700):
            capped_relay.events.append(announcement(keys, f"s{i}", now - i))

        client = await started_client(capped_relay.url, capped_relay)
        try:
            before = capped_relay.req_count
            with pytest.raises(DiscoveryCut) as cut:
                await client.discover_datastreams(limit=None)
            reqs = capped_relay.req_count - before
        finally:
            await client.stop()

        assert [s.stream_name for s in cut.value.datastreams] == [
            f"s{i}" for i in range(1200)]
        assert reqs == 3
        assert capped_relay.url in str(cut.value)

    @pytest.mark.asyncio
    async def test_all_within_the_budget_is_the_whole_list(
            self, capped_relay, monkeypatch):
        self.budget_of(monkeypatch, 1200)
        keys = Keys.generate()
        now = int(time.time())
        for i in range(1200):
            capped_relay.events.append(announcement(keys, f"s{i}", now - i))

        streams, _ = await self.discovers(capped_relay)

        assert len(streams) == 1200

    @pytest.mark.asyncio
    async def test_a_limit_met_within_the_budget_is_not_cut(
            self, capped_relay, monkeypatch):
        self.budget_of(monkeypatch, 100)
        keys = Keys.generate()
        now = int(time.time())
        for i in range(700):
            capped_relay.events.append(announcement(keys, f"s{i}", now - i))

        streams, _ = await self.discovers(capped_relay, limit=100)

        assert len(streams) == 100

    @pytest.mark.parametrize("unlisted", ["deleted", "replaced"])
    @pytest.mark.asyncio
    async def test_those_not_listed_are_held_too(
            self, capped_relay, monkeypatch, unlisted):
        """A deleted listing, or an older version of one, is remembered."""
        self.budget_of(monkeypatch, 600)
        keys = Keys.generate()
        now = int(time.time())
        for i in range(700):
            capped_relay.events.append(announcement(
                keys, "s" if unlisted == "replaced" else f"s{i}", now - i,
                deleted=unlisted == "deleted"))

        with pytest.raises(DiscoveryCut) as cut:
            await self.discovers(capped_relay)

        assert len(cut.value.datastreams) == (unlisted == "replaced")

    @pytest.mark.asyncio
    async def test_the_budget_is_of_weight_not_of_number(
            self, capped_relay, monkeypatch):
        """200 small announcements fit where 200 large ones do not."""
        monkeypatch.setattr(
            client_module, "DISCOVERY_BYTE_BUDGET", 512 << 10)
        keys = Keys.generate()
        now = int(time.time())
        for i in range(200):
            capped_relay.events.append(announcement(keys, f"s{i}", now - i))
        streams, _ = await self.discovers(capped_relay)
        assert len(streams) == 200

        capped_relay.events.clear()
        for i in range(200):
            capped_relay.events.append(announcement(
                keys, f"s{i}", now - i, description="x" * 4000))
        with pytest.raises(DiscoveryCut) as cut:
            await self.discovers(capped_relay)
        # 4,000 bytes and more each, of the 512 KiB
        assert 80 < len(cut.value.datastreams) < 132

    @pytest.mark.asyncio
    async def test_a_forged_listing_is_held_too(
            self, capped_relay, monkeypatch):
        """Another's metadata under its own name is not listed, and is
        remembered."""
        self.budget_of(monkeypatch, 600)
        keys, other = Keys.generate(), Keys.generate()
        now = int(time.time())
        for i in range(700):
            meta = announcement(other, f"s{i}", now - i)["content"]
            capped_relay.events.append(signed_event(
                keys, KIND_DATASTREAM_ANNOUNCE, meta,
                [["d", f"s{i}"]], now - i))

        with pytest.raises(DiscoveryCut) as cut:
            await self.discovers(capped_relay)

        assert cut.value.datastreams == []

    @pytest.mark.parametrize(
        "unlisted", ["forged", "replaced", "deleted", "not JSON"])
    @pytest.mark.asyncio
    async def test_the_content_of_one_not_listed_is_not_weighed(
            self, capped_relay, monkeypatch, unlisted):
        """It is not kept, so however heavy it is the list stays whole."""
        monkeypatch.setattr(client_module, "DISCOVERY_BYTE_BUDGET", 2 << 20)
        keys, other = Keys.generate(), Keys.generate()
        now = int(time.time())
        heavy = "{" * 6000
        assert client_module._weight(heavy) > 1 << 20
        capped_relay.events.append(announcement(keys, "s", now))
        for i in range(1, 21):
            name, at = "s" if unlisted == "replaced" else f"j{i}", now - i
            if unlisted == "not JSON":
                event = signed_event(keys, KIND_DATASTREAM_ANNOUNCE, heavy,
                                     [["d", name]], at)
            elif unlisted == "forged":
                meta = announcement(other, name, at, description=heavy)
                event = signed_event(keys, KIND_DATASTREAM_ANNOUNCE,
                                     meta["content"], [["d", name]], at)
            else:
                event = announcement(keys, name, at, description=heavy,
                                     deleted=unlisted == "deleted")
            capped_relay.events.append(event)
        for i in range(200):
            capped_relay.events.append(
                announcement(keys, f"s{i}", now - 100 - i))

        streams, _ = await self.discovers(capped_relay)

        assert [s.stream_name for s in streams] == [
            "s", *(f"s{i}" for i in range(200))]

    @pytest.mark.asyncio
    async def test_a_name_is_weighed_by_its_length_whatever_its_marks(
            self, capped_relay, monkeypatch):
        """It is never parsed, so it holds what any name of its length does."""
        monkeypatch.setattr(client_module, "DISCOVERY_BYTE_BUDGET", 2 << 20)
        keys = Keys.generate()
        now = int(time.time())
        marks = "{[,:" * 1500
        assert client_module._weight(marks) > 1 << 19
        capped_relay.events.append(announcement(keys, "s", now))
        for i in range(1, 21):
            capped_relay.events.append(signed_event(
                keys, KIND_DATASTREAM_ANNOUNCE, "",
                [["d", f"{i}-{marks}"]], now - i))
        for i in range(200):
            capped_relay.events.append(
                announcement(keys, f"s{i}", now - 100 - i))

        streams, _ = await self.discovers(capped_relay)

        assert [s.stream_name for s in streams] == [
            "s", *(f"s{i}" for i in range(200))]

    @pytest.mark.asyncio
    async def test_the_name_an_announcement_is_filed_under_is_weighed(
            self, capped_relay, monkeypatch):
        """It is remembered, however little the content says."""
        monkeypatch.setattr(client_module, "DISCOVERY_BYTE_BUDGET", 2 << 20)
        keys = Keys.generate()
        now = int(time.time())
        for i in range(200):
            capped_relay.events.append(signed_event(
                keys, KIND_DATASTREAM_ANNOUNCE, "",
                [["d", f"{i}-" + "x" * 4000], ["status", "deleted"]], now - i))

        with pytest.raises(DiscoveryCut):
            await self.discovers(capped_relay)

    @pytest.mark.asyncio
    async def test_each_discovery_has_the_whole_budget(
            self, capped_relay, monkeypatch):
        self.budget_of(monkeypatch, 600)
        keys = Keys.generate()
        now = int(time.time())
        for i in range(400):
            capped_relay.events.append(announcement(keys, f"s{i}", now - i))

        client = await started_client(capped_relay.url, capped_relay)
        try:
            first = await client.discover_datastreams(limit=None)
            second = await client.discover_datastreams(limit=None)
        finally:
            await client.stop()

        assert (len(first), len(second)) == (400, 400)

    def test_the_cut_says_where_how_far_and_at_what_budget(self):
        """It is what a log shows of a cut."""
        cut = DiscoveryCut("wss://a.example, wss://b.example", [1, 2, 3])
        budget = client_module.DISCOVERY_BYTE_BUDGET >> 20
        for said in ("wss://a.example, wss://b.example", " 3 streams",
                     f" {budget} MiB"):
            assert said in str(cut)

    def test_the_package_gives_it(self):
        assert "DiscoveryCut" in satori_nostr.__all__
        assert satori_nostr.DiscoveryCut is client_module.DiscoveryCut


class TestListedWeight:
    """A listed announcement weighs what is kept of it, its id, coordinate and
    listing, as they stand in memory (_kept_size)."""

    def test_it_is_the_size_of_all_that_is_held_but_the_field_names(self):
        number, metadata = [1.5], {}
        metadata["k"] = {"j": number}
        listing = DatastreamMetadata(
            stream_name="s", nostr_pubkey="p" * 64, name="n",
            description="d" * 100, encrypted=False, price_per_obs=1000,
            created_at=1_700_000_000, cadence_seconds=60, tags=["a", "bb"],
            metadata=metadata)
        coord = (listing.nostr_pubkey, listing.stream_name)
        kept = ("e" * 64, coord, listing)

        held = [kept, kept[0], coord, *coord,
                listing, listing.__dict__, *listing.__dict__.values(),
                *listing.tags,
                "k", metadata["k"], "j", number, number[0]]

        assert client_module._kept_size(kept) == sum(map(sys.getsizeof, held))

    @pytest.mark.parametrize("fields", [
        {},
        {"metadata": {"a": [1.5] * 200, "b": [1000] * 200, "c": [{}] * 200}},
        {"metadata": {str(i): None for i in range(200)}},
        {"description": "\U0001F600" * 2000, "tags": ["é€"] * 200},
    ], ids=["plain", "numbers", "keys", "wide text"])
    def test_it_is_no_less_than_the_memory_taken(self, fields):
        data = json.loads(announcement(Keys.generate(), "@", 0)["content"])
        text = json.dumps({**data, **fields})
        texts = [text.replace('"@"', f'"s{i:03}"') for i in range(200)]
        kept = [None] * len(texts)

        tracemalloc.start()
        try:
            for i, content in enumerate(texts):
                listing = DatastreamMetadata.from_json(content)
                kept[i] = (f"{i:064}", (f"{i:064}", listing.stream_name),
                           listing)
            weighed = sum(map(client_module._kept_size, kept))
            held = tracemalloc.get_traced_memory()[0]
        finally:
            tracemalloc.stop()

        assert weighed >= held

    @pytest.mark.parametrize("char", ["\u00e9", "\u20ac", "\U0001F600"])
    def test_it_is_no_less_than_held_once_its_name_is_looked_up(self, char):
        """A caller asks its database about each stream by name, and SQLite
        leaves a UTF-8 copy on a str that is not ASCII."""
        data = json.loads(announcement(Keys.generate(), "@", 0)["content"])
        texts = [json.dumps({**data, "stream_name": f"{char * 2000}{i:03}",
                             "name": ""}) for i in range(50)]
        db = sqlite3.connect(":memory:")
        db.execute("select ?", ("",)).fetchone()
        kept = [None] * len(texts)

        tracemalloc.start()
        try:
            for i, content in enumerate(texts):
                listing = DatastreamMetadata.from_json(content)
                name = (listing.stream_name + "x")[:-1]  # the d tag's own str
                kept[i] = (f"{i:064}", (f"{i:064}", name), listing)
            weighed = sum(map(client_module._kept_size, kept))
            for _, _, listing in kept:
                db.execute("select ?", (listing.stream_name,)).fetchone()
            held = tracemalloc.get_traced_memory()[0]
        finally:
            tracemalloc.stop()
            db.close()

        assert weighed >= held

    @pytest.mark.asyncio
    async def test_a_discovery_weighs_each_listed_one_so(
            self, capped_relay, monkeypatch):
        """Room for exactly what is kept of them all lists them all, and a
        byte less does not."""
        keys = Keys.generate()
        me, now = keys.public_key().to_hex(), int(time.time())
        events = [announcement(keys, f"s{i:02}", now - i) for i in range(20)]
        capped_relay.events += events
        most = sum(client_module._kept_size((
            e["id"], (me, f"s{i:02}"),
            DatastreamMetadata.from_json(e["content"])))
            for i, e in enumerate(events))

        monkeypatch.setattr(client_module, "DISCOVERY_BYTE_BUDGET", most)
        streams, _ = await TestDiscoveryBudget.discovers(capped_relay)
        assert len(streams) == 20

        monkeypatch.setattr(client_module, "DISCOVERY_BYTE_BUDGET", most - 1)
        with pytest.raises(DiscoveryCut) as cut:
            await TestDiscoveryBudget.discovers(capped_relay)
        assert len(cut.value.datastreams) == 19


def nesting(keys: Keys, stream_name: str, created_at: int, field: str,
            depth: int) -> dict:
    """An announcement whose listing nests `depth` deep, the object itself
    counted, by what `field` holds."""
    data = json.loads(
        announcement(keys, stream_name, created_at)["content"])
    of_dicts = field == "metadata"
    value = {} if of_dicts else []
    for _ in range(depth - 2):
        value = {"a": value} if of_dicts else [value]
    data[field] = value
    return signed_event(
        keys, KIND_DATASTREAM_ANNOUNCE, json.dumps(data),
        [["d", stream_name], ["satori", "datastream"]], created_at)


class TestListingDepth:
    """A listing nests LISTING_DEPTH_LIMIT deep at most, the object itself
    counted; a deeper one is not listed."""

    @pytest.mark.parametrize("field", ["metadata", "tags", "name"])
    @pytest.mark.asyncio
    async def test_one_at_the_limit_is_listed_and_one_past_it_is_not(
            self, capped_relay, field):
        keys = Keys.generate()
        me, now = keys.public_key().to_hex(), int(time.time())
        past = nesting(keys, "past", now, field, LISTING_DEPTH_LIMIT + 1)
        at = nesting(keys, "at", now - 1, field, LISTING_DEPTH_LIMIT)
        capped_relay.events += [past, at, announcement(keys, "flat", now - 2)]

        client = await started_client(capped_relay.url, capped_relay)
        try:
            listed = await client.discover_datastreams(limit=None)
            found = await client.find_datastreams(
                [(me, "past"), (me, "at"), (me, "flat")])
        finally:
            await client.stop()

        assert [s.stream_name for s in listed] == ["at", "flat"]
        assert set(found) == {(me, "at"), (me, "flat")}
        copy = json.loads(at["content"])[field]
        assert listed[0].to_dict()[field] == copy
        assert found[(me, "at")].to_dict()[field] == copy

    @pytest.mark.asyncio
    async def test_one_past_the_limit_weighs_as_one_not_listed(
            self, capped_relay, monkeypatch):
        weigh, weighed = client_module._weight, []
        monkeypatch.setattr(
            client_module, "_weight",
            lambda item: weighed.append(item) or weigh(item))
        keys = Keys.generate()
        me = keys.public_key().to_hex()
        past = nesting(keys, "past", int(time.time()), "metadata",
                       LISTING_DEPTH_LIMIT + 1)
        capped_relay.events.append(past)

        client = await started_client(capped_relay.url, capped_relay)
        try:
            assert await client.discover_datastreams(limit=None) == []
        finally:
            await client.stop()

        assert weighed == [(past["id"], (me, "xxxx"), "")]

    def test_one_however_deep_is_refused_without_recursing_into_it(
            self, monkeypatch):
        """Whatever depth json.loads hands over."""
        value = []
        for _ in range(100_000):
            value = [value]
        monkeypatch.setattr(models.json, "loads", lambda text: {"tags": value})

        with pytest.raises(ValueError):
            DatastreamMetadata.from_json("")


class TestBatchedLookups:

    @pytest.mark.asyncio
    async def test_find_datastreams_returns_only_requested(self, capped_relay):
        a, b = Keys.generate(), Keys.generate()
        now = int(time.time())
        for i in range(50):
            capped_relay.events.append(announcement(a, f"s{i}", now - i))
            capped_relay.events.append(announcement(b, f"s{i}", now - i))
        capped_relay.events.append(
            announcement(a, "dead", now, deleted=True))
        a_hex, b_hex = a.public_key().to_hex(), b.public_key().to_hex()
        wanted = [(a_hex, "s1"), (a_hex, "s2"), (b_hex, "s3"),
                  (a_hex, "dead"), (a_hex, "missing")]

        client = await started_client(capped_relay.url, capped_relay)
        try:
            before = capped_relay.req_count
            found = await client.find_datastreams(wanted)
            reqs = capped_relay.req_count - before
        finally:
            await client.stop()

        assert set(found) == {(a_hex, "s1"), (a_hex, "s2"), (b_hex, "s3")}
        assert found[(b_hex, "s3")].nostr_pubkey == b_hex
        assert reqs == 1

    @pytest.mark.asyncio
    async def test_last_observation_events_batched(self, capped_relay):
        now = int(time.time())
        providers = [Keys.generate() for _ in range(250)]
        pairs = []
        for k in providers:
            for n in ("x", "y"):
                # Old and new version of each coordinate
                capped_relay.events.append(observation(k, n, now - 500))
                capped_relay.events.append(observation(k, n, now - 5, "2"))
                pairs.append((k.public_key().to_hex(), n))

        client = await started_client(capped_relay.url, capped_relay)
        try:
            before = capped_relay.req_count
            latest = await client.get_last_observation_events(pairs)
            reqs = capped_relay.req_count - before
            parsed = client.parse_observation_event(latest[pairs[0]])
        finally:
            await client.stop()

        assert set(latest) == set(pairs)
        assert all(e.created_at().as_secs() == now - 5
                   for e in latest.values())
        assert parsed.observation.value == "2"
        # 250 authors -> 250 filters -> 2 REQs (200 filters each max)
        assert reqs == 2


class TestFollowedAuthors:

    async def _drain_observations(self, client, seconds=1.0):
        got = []
        async def pull():
            async for obs in client.observations():
                got.append(obs)
        try:
            await asyncio.wait_for(pull(), timeout=seconds)
        except asyncio.TimeoutError:
            pass
        return got

    @pytest.mark.asyncio
    async def test_default_receives_all_public_observations(
            self, capped_relay):
        a, b = Keys.generate(), Keys.generate()
        client = await started_client(capped_relay.url, capped_relay)
        pa = await started_client(capped_relay.url, keys=a)
        pb = await started_client(capped_relay.url, keys=b)
        try:
            await pa._client.send_event(EventBuilder(
                Kind(34601), '').tags([]).finalize(a))  # warm-up no-op
            for keys, pub in ((a, pa), (b, pb)):
                ev = observation(keys, "s", int(time.time()))
                from nostr_sdk import Event
                await pub._client.send_event(Event.from_json(json.dumps(ev)))
            got = await self._drain_observations(client)
        finally:
            for c in (client, pa, pb):
                await c.stop()
        assert {o.nostr_pubkey for o in got} == {
            a.public_key().to_hex(), b.public_key().to_hex()}

    @pytest.mark.asyncio
    async def test_followed_authors_scopes_public_events(self, capped_relay):
        from nostr_sdk import Event
        from satorilib.satori_nostr.models import KIND_SUBSCRIPTION_ANNOUNCE
        me, a, b = Keys.generate(), Keys.generate(), Keys.generate()
        a_hex, b_hex = a.public_key().to_hex(), b.public_key().to_hex()
        client = await started_client(capped_relay.url, capped_relay, keys=me)
        pub = await started_client(capped_relay.url)
        try:
            await client.set_followed_authors([a_hex])
            now = int(time.time())
            events = [
                observation(a, "s", now),
                observation(b, "s", now),
                # b tells us (p tag) it subscribed to our stream
                signed_event(b, KIND_SUBSCRIPTION_ANNOUNCE, json.dumps({
                    "subscriber_pubkey": b_hex, "stream_name": "mine",
                    "nostr_pubkey": me.public_key().to_hex(),
                    "timestamp": now, "payment_channel": None}),
                    [["d", "mine"], ["p", me.public_key().to_hex()]], now),
            ]
            for ev in events:
                await pub._client.send_event(Event.from_json(json.dumps(ev)))
            got = await self._drain_observations(client)
            subscribers = []
            while not client._subscription_queue.empty():
                subscribers.append(client._subscription_queue.get_nowait().subscription.subscriber_pubkey)
        finally:
            await client.stop()
            await pub.stop()

        assert [o.nostr_pubkey for o in got] == [a_hex]
        assert b_hex in subscribers

    @pytest.mark.asyncio
    async def test_followed_authors_clear_and_resume(self, capped_relay):
        from nostr_sdk import Event
        a = Keys.generate()
        a_hex = a.public_key().to_hex()
        client = await started_client(capped_relay.url, capped_relay)
        pub = await started_client(capped_relay.url)

        async def send(name):
            ev = observation(a, name, int(time.time()))
            await pub._client.send_event(Event.from_json(json.dumps(ev)))
        try:
            await client.set_followed_authors([])
            await send("while-cleared")
            cleared = await self._drain_observations(client, 0.5)
            await client.set_followed_authors([a_hex])
            await send("after-follow")
            followed = await self._drain_observations(client)
        finally:
            await client.stop()
            await pub.stop()
        assert cleared == []
        # Following replays what the relay stored meanwhile, then live
        assert sorted(o.stream_name for o in followed) == [
            "after-follow", "while-cleared"]


class TestFollowedStreams:
    """A neuron asks a relay for the streams it subscribed to, not for
    everything their author publishes."""

    _drain_observations = TestFollowedAuthors._drain_observations

    async def _send(self, pub, *events):
        from nostr_sdk import Event
        for ev in events:
            await pub._client.send_event(Event.from_json(json.dumps(ev)))

    @pytest.mark.asyncio
    async def test_only_the_named_streams_of_an_author_arrive(self, capped_relay):
        a, b = Keys.generate(), Keys.generate()
        a_hex = a.public_key().to_hex()
        client = await started_client(capped_relay.url, capped_relay)
        pub = await started_client(capped_relay.url)
        try:
            await client.set_followed_streams([(a_hex, "gold"), (a_hex, "bitcoin")])
            now = int(time.time())
            await self._send(
                pub,
                observation(a, "gold", now),
                observation(a, "bitcoin", now),
                observation(a, "eth", now),   # same author, not followed
                observation(b, "gold", now))  # same name, another author
            got = await self._drain_observations(client)
        finally:
            await client.stop()
            await pub.stop()
        assert sorted((o.nostr_pubkey, o.stream_name) for o in got) == [
            (a_hex, "bitcoin"), (a_hex, "gold")]

    @pytest.mark.asyncio
    async def test_an_unchanged_set_sends_no_new_request(self, capped_relay):
        a_hex = Keys.generate().public_key().to_hex()
        client = await started_client(capped_relay.url, capped_relay)
        try:
            await client.set_followed_streams([(a_hex, "gold"), (a_hex, "eth")])
            await asyncio.sleep(0.2)
            before = capped_relay.req_count
            await client.set_followed_streams([(a_hex, "eth"), (a_hex, "gold")])
            await asyncio.sleep(0.2)
            same = capped_relay.req_count - before
            await client.set_followed_streams([(a_hex, "gold")])
            await asyncio.sleep(0.2)
            changed = capped_relay.req_count - before
        finally:
            await client.stop()
        # A new request makes the relay send every stored value again.
        assert (same, changed) == (0, 1)

    @pytest.mark.asyncio
    async def test_follow_public_off_gets_nothing_until_told_what_to_follow(self, capped_relay):
        a = Keys.generate()
        a_hex = a.public_key().to_hex()
        client = SatoriNostr(SatoriNostrConfig(
            keys=Keys.generate().secret_key().to_hex(),
            relay_urls=[capped_relay.url], follow_public=False))
        await client.start()
        pub = await started_client(capped_relay.url)
        try:
            now = int(time.time())
            await self._send(pub, observation(a, "gold", now), observation(a, "eth", now))
            before = await self._drain_observations(client, 0.5)
            await client.set_followed_streams([(a_hex, "gold")])
            after = await self._drain_observations(client)
        finally:
            await client.stop()
            await pub.stop()
        assert before == []
        # Following sends what the relay holds: the latest value of that stream.
        assert [o.stream_name for o in after] == ["gold"]

    @pytest.mark.asyncio
    async def test_what_start_asks_the_relay_for(self, capped_relay):
        async def asked(**config):
            keys = Keys.generate()
            client = SatoriNostr(SatoriNostrConfig(
                keys=keys.secret_key().to_hex(), relay_urls=[capped_relay.url], **config))
            before = capped_relay.req_count
            await client.start()
            try:
                await asyncio.sleep(0.3)
                filters = [f for subs in capped_relay._live_subs.values()
                           for fs in subs.values() for f in fs]
                return keys.public_key().to_hex(), capped_relay.req_count - before, filters
            finally:
                await client.stop()
                await asyncio.sleep(0.1)

        assert (await asked(follow_public=False, follow_addressed=False))[1:] == (0, [])
        assert (await asked(follow_public=False, follow_addressed=False, direct=True))[1:] == (0, [])
        us, reqs, filters = await asked()
        assert reqs == 2
        assert sorted(filters, key=lambda f: "#p" in f) == [
            {"kinds": [34601]}, {"kinds": [34601, 34602, 34603, 34609], "#p": [us]}]

    @pytest.mark.asyncio
    async def test_more_authors_than_one_request_holds_follows_them_whole(self, capped_relay):
        authors = [Keys.generate() for _ in range(201)]
        client = await started_client(capped_relay.url, capped_relay)
        pub = await started_client(capped_relay.url)
        try:
            await client.set_followed_streams(
                [(k.public_key().to_hex(), "s") for k in authors])
            now = int(time.time())
            await self._send(pub, observation(authors[200], "s", now))
            got = await self._drain_observations(client)
        finally:
            await client.stop()
            await pub.stop()
        assert [o.stream_name for o in got] == ["s"]


class TestFollowedNames:
    """A reader that knows stream names and not their authors (central
    reading every neuron's predictions) follows by name."""

    _drain_observations = TestFollowedAuthors._drain_observations
    _send = TestFollowedStreams._send

    @pytest.mark.asyncio
    async def test_every_authors_stream_of_a_followed_name_arrives_and_no_other(self, capped_relay):
        a, b = Keys.generate(), Keys.generate()
        client = await started_client(capped_relay.url, capped_relay)
        pub = await started_client(capped_relay.url)
        try:
            await client.set_followed_names(["bitcoin_pred", "gold_pred"])
            now = int(time.time())
            await self._send(
                pub,
                observation(a, "bitcoin_pred", now),
                observation(b, "bitcoin_pred", now),
                observation(b, "gold_pred", now),
                observation(a, "weather_pred", now))   # a name not followed
            got = await self._drain_observations(client)
        finally:
            await client.stop()
            await pub.stop()
        assert sorted((o.nostr_pubkey, o.stream_name) for o in got) == sorted([
            (a.public_key().to_hex(), "bitcoin_pred"),
            (b.public_key().to_hex(), "bitcoin_pred"),
            (b.public_key().to_hex(), "gold_pred")])

    @pytest.mark.asyncio
    async def test_since_leaves_out_what_the_relay_stored_before(self, capped_relay):
        a, b = Keys.generate(), Keys.generate()
        # Nothing public is followed until the names are set, as central's collector connects.
        client = SatoriNostr(SatoriNostrConfig(
            keys=Keys.generate().secret_key().to_hex(), relay_urls=[capped_relay.url], follow_public=False))
        await client.start()
        pub = await started_client(capped_relay.url)
        try:
            now = int(time.time())
            await self._send(
                pub,
                observation(a, "bitcoin_pred", now - 7200),   # stored two hours ago
                observation(b, "bitcoin_pred", now))
            await asyncio.sleep(0.2)
            await client.set_followed_names(["bitcoin_pred"], since=now - 3600)
            got = await self._drain_observations(client)
        finally:
            await client.stop()
            await pub.stop()
        assert [o.nostr_pubkey for o in got] == [b.public_key().to_hex()]
