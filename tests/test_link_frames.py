"""What a direct link's peer sends that its client is not given (client.LinkFrames)."""
import asyncio
import json
import logging

import pytest
from nostr_sdk import EventBuilder, Keys, Kind, Tag

from satorilib.satori_nostr import DatastreamMetadata, LinkFrames, SatoriNostr, SatoriNostrConfig
from satorilib.satori_nostr import client as client_module

KiB = 1024


def event(tags: list, content: str = "x") -> str:
    """A signed event's JSON."""
    unsigned = EventBuilder(Kind(34601), content).tags([Tag.parse(t) for t in tags])
    return unsigned.finalize(Keys.generate()).as_json()


def frame(body: str) -> str:
    return '["EVENT","s",%s]' % body


def of_values(values: int) -> list:
    """Tags holding `values` values in all, a name and a value each."""
    return [["t", str(n)] for n in range(values // 2)] + [["x"]] * (values % 2)


def passes(*frames: str) -> list[bool]:
    async def asked():  # a refusal is warned of on a running loop
        of_link = LinkFrames("peer")
        said = [of_link(f) for f in frames]
        of_link.end()
        return said
    return asyncio.run(asked())


class TestItsSize:

    def test_25_kib_of_utf_8_is_given_and_a_byte_over_is_not(self):
        def of(size: int) -> str:
            room = size - len('["NOTICE",""]')  # two bytes a character: the limit counts bytes
            return '["NOTICE","%s"]' % ("é" * (room // 2) + "x" * (room % 2))

        assert len(of(25 * KiB).encode()) == 25 * KiB
        assert passes(of(25 * KiB), of(25 * KiB + 1)) == [True, False]


class TestItsTags:

    def test_128_values_in_all_are_given_and_129_are_not(self):
        in_one_tag = lambda n: [["d", "s"], ["t"] * (n - 2)]

        assert passes(frame(event(of_values(128))), frame(event(of_values(129)))) == [True, False]
        assert passes(frame(event(in_one_tag(128))), frame(event(in_one_tag(129)))) == [True, False]

    @pytest.mark.asyncio
    async def test_an_announcement_of_ours_with_as_many_tags_as_a_reader_takes_is_given(self, relay):
        me = Keys.generate()
        metadata = DatastreamMetadata(
            stream_name="s", nostr_pubkey=me.public_key().to_hex(), name="s", description="", encrypted=False,
            price_per_obs=0, created_at=1, cadence_seconds=60, tags=["topic%d" % n for n in range(57)],
            metadata={"source_stream_name": "other", "source_provider_pubkey": me.public_key().to_hex()},
            approval_required=True)

        client = SatoriNostr(SatoriNostrConfig(keys=me.secret_key().to_hex(), relay_urls=[relay.url],
                                               follow_public=False, direct=True))
        await client.start()
        try:
            await client.announce_datastream(metadata)
        finally:
            await client.stop()
        [sent] = relay.events

        assert len(sent["tags"]) == 64 and sum(map(len, sent["tags"])) == 128
        assert LinkFrames("peer")(json.dumps(["EVENT", "s", sent]))


class TestTheRestOfNip01:

    def test_what_an_honest_link_says_beside_its_events_is_given(self):
        assert passes('["EOSE","s"]', '["CLOSED","s","error: too many filters"]',
                      '["OK","' + "0" * 64 + '",false,"blocked: no"]', '["NOTICE","hi"]') == [True] * 4


def as_list(body: str) -> str:
    e = json.loads(body)
    return json.dumps([e[k] for k in ("id", "pubkey", "created_at", "kind", "tags", "content", "sig")])


FINE = event([["d", "s"]])
MANY = event(of_values(129))


@pytest.mark.parametrize("sent", [
    frame(as_list(MANY)),                                      # the library reads an event written as a list
    frame(as_list(FINE)),
    '["EVENT","s",%s,%s]' % (FINE, MANY),                      # the library reads the first of the two,
    '["EVENT","s",%s,%s]' % (MANY, FINE),                      # so the one looked at must not be the last
    '["EVENT","s"]',
    frame(FINE[:-1] + ',"tags":[]}'),
    frame('{"tags":' + json.dumps(of_values(129)) + "," + FINE[1:]),
    frame(FINE[:-1] + ',"x":1,"x":2}'),                        # the library reads past an unknown name said twice
    frame(FINE[:-1] + ',"x":' + "1" * 5000 + "}"),             # and past a number our parser will not take
    frame(json.dumps({**json.loads(FINE), "tags": "d"})),
    frame(json.dumps({**json.loads(FINE), "tags": [{"d": "s"}]})),
    frame(json.dumps({k: v for k, v in json.loads(FINE).items() if k != "tags"})),
    frame(json.dumps(FINE)),                                   # an event as a string of JSON
    '{"0":"EVENT"}', '"EVENT"', "7", "[]", "not JSON", "\ud800",
], ids=["list", "small list", "two events", "two events, the big one first", "no event", "tags twice", "tags twice, the other first",
        "unknown name twice", "long number", "tags a string", "a tag an object", "no tags", "event a string",
        "object", "string", "number", "empty", "not JSON", "not text"])
def test_what_cannot_be_read_as_nip_01_has_it_is_not_given(sent):
    assert passes(sent) == [False]


def test_one_nested_deeper_than_our_parser_goes_is_not_given(monkeypatch):
    """How deep that is varies by Python and by what has run before."""
    def too_deep(*args, **kwargs):
        raise RecursionError
    monkeypatch.setattr(client_module.json, "loads", too_deep)

    assert passes(frame(FINE)) == [False]


@pytest.mark.asyncio
async def test_what_is_not_given_is_counted_and_told_when_it_begins_then_once_an_interval_and_at_the_end(
        caplog, monkeypatch):
    monkeypatch.setattr(client_module, "DROP_WARN_EVERY", 0.5)
    said = lambda: [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    of_link = LinkFrames("webrtc:npub1abc")

    for _ in range(5):
        assert not of_link("not JSON")

    assert of_link.dropped == 5
    assert said() == ["direct link webrtc:npub1abc: dropped 1 frames no honest link sends (1 in all)"]
    await asyncio.sleep(0.8)
    assert said()[1:] == ["direct link webrtc:npub1abc: dropped 4 frames no honest link sends (5 in all)"]
    of_link("not JSON")
    assert len(said()) == 2, "not a line a frame"

    of_link.end()

    assert said()[2:] == ["direct link webrtc:npub1abc: dropped 1 frames no honest link sends (6 in all)"]
