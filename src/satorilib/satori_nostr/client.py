"""Core SatoriNostr client for datastream pub/sub over Nostr.

Provides APIs for:
- Providers: announcing streams, publishing observations, receiving payments
- Subscribers: discovering streams, subscribing, sending payments, receiving data
"""
import asyncio
import logging
import os
import sys
import threading
import time
import json
import weakref
from typing import Optional, AsyncIterator
from dataclasses import dataclass
from datetime import timedelta

from nostr_sdk import (
    Keys,
    Client,
    ClientBuilder,
    Filter,
    Kind,
    EventBuilder,
    Tag,
    PublicKey,
    Event,
    SecretKey,
    Timestamp,
    RelayLimits,
    RelayStatus,
    RelayUrl,
    ReqTarget,
)

from .models import (
    SatoriNostrConfig,
    DatastreamMetadata,
    DatastreamObservation,
    SubscriptionAnnouncement,
    PaymentNotification,
    InboundObservation,
    InboundPayment,
    InboundSubscription,
    AccessRequest,
    InboundAccessRequest,
    KIND_DATASTREAM_ANNOUNCE,
    KIND_DATASTREAM_DATA,
    KIND_SUBSCRIPTION_ANNOUNCE,
    KIND_PAYMENT,
    KIND_ACCESS_REQUEST,
    KIND_STREAM_HISTORY,
    KIND_SIGNAL,
    DIRECT_TAG,
    compute_stream_topic_tag,
)
from .dedupe import DedupeCache
from .encryption import (
    encrypt_json,
    decrypt_json,
    encrypt_observation,
    decrypt_observation,
    decrypt_nip44,
    is_nip04,
    encrypt_payment,
    decrypt_payment,
    EncryptionError,
)

# Satori relays (embedded strfry) return at most maxFilterLimit = 500
# events per filter and accept at most maxReqFilterSize = 200 filters
# per REQ.
DISCOVERY_PAGE_SIZE = 500
FILTER_CHUNK_SIZE = 200
# A relay drops a request above its message size limit without a word
# (strfry: 128 KB by default), and the reader then waits out its timeout
# for nothing. Requests of many names are kept well below it.
REQUEST_BYTE_LIMIT = 60_000
FOLLOW_SUBSCRIPTION_ID = "satori-follow"
# Seconds between two warnings of one that goes on dropping (_Drops).
DROP_WARN_EVERY = 600
# What a nostr-sdk Client takes in (_new_client), before our code reads any of
# it. A relay's message over MESSAGE_BYTE_LIMIT (the largest event and 1 KiB for
# its envelope) is dropped unsaid, and so is an event over EVENT_TAG_LIMIT tags:
# ours carry 7 at most, an announcement one more for each topic. A relay's
# client takes an event only where it answers a request of ours and matches its
# filter (verify_subscriptions), and only up to its kind's size (_byte_limit):
# a piece of a stream's history of 750 rows, the largest we build of numbers, is
# under 20 KiB at its worst, and our largest other event is a link setup of
# 6.5 KB. The two go together: without the first a relay could put an event of
# the history's size into any subscription. A direct link's client has neither,
# since its peer's frames are judged before it (LinkFrames), and takes any event
# up to HISTORY_BYTE_LIMIT. Of what our listener has not read yet the library
# keeps the newest of its notification slots, an event taking two: a relay's
# client 2048 events, a direct link's 512. A connect burst can be more: a relay
# caps what it sends for each filter (strfry: 500), and one request holds
# several. Past those numbers, a burst the listener has not read loses its
# oldest, unsaid. What a fetch brings passes through the same slots.
EVENT_BYTE_LIMIT = 8 * 1024
HISTORY_BYTE_LIMIT = 24 * 1024
MESSAGE_BYTE_LIMIT = 25 * 1024
EVENT_TAG_LIMIT = 64
NOTIFICATION_SLOTS = 4096
LINK_NOTIFICATION_SLOTS = 1024
# A direct link's peer is any stranger who publishes a stream, so a frame of its
# that no honest link sends is not given to the link's client at all
# (LinkFrames): one over MESSAGE_BYTE_LIMIT, or an event whose tags hold more
# than LINK_TAG_VALUE_LIMIT values in all. A tag of ours is a name and a value,
# and there are EVENT_TAG_LIMIT of them at most.
LINK_TAG_VALUE_LIMIT = 2 * EVENT_TAG_LIMIT

# The nostr-sdk Clients no SatoriNostr is using. A Client that is let go of is
# sometimes never freed by its Rust side (~6.17 MB left behind each time; it
# shows when the box is busy, 65 in 100 cycles on one CPU, 1 to 3 in 100
# unloaded; tests/test_client_stop.py is the measure), and no pause or close
# order we tried cured it. A Client that is never let go of never leaks, so
# stop() puts its Client back here, cleaned, and start() takes one from here.
# Since 0.45 a Client takes no signer, so any SatoriNostr can take any idle
# one. No cap: the pool is as big as the most SatoriNostr ever running at once
# (a Client is in it only while no SatoriNostr has it), which the neuron
# bounds: its relays plus 8 out links. A direct link's Clients are built with
# fewer notification slots, so they wait in a pool of their own.
_idle_clients: list[Client] = []
_idle_link_clients: list[Client] = []

log = logging.getLogger(__name__)


def _byte_limit(kind: int) -> int:
    """The most bytes of JSON a relay's client takes in an event of `kind`."""
    return HISTORY_BYTE_LIMIT if kind == KIND_STREAM_HISTORY else EVENT_BYTE_LIMIT


def _new_client(link: bool) -> Client:
    """A nostr-sdk Client, a direct link's or a relay's: the one place one is
    built."""
    limits = (RelayLimits()
              .message_max_size(MESSAGE_BYTE_LIMIT)
              .event_max_size(HISTORY_BYTE_LIMIT if link else EVENT_BYTE_LIMIT)
              .event_max_num_tags(EVENT_TAG_LIMIT)
              # the library has its own for a contact list: 10,000
              .event_max_num_tags_per_kind(Kind(3), EVENT_TAG_LIMIT))
    builder = ClientBuilder()
    if link:
        builder = builder.notification_channel_size(LINK_NOTIFICATION_SLOTS)
    else:
        limits = limits.event_max_size_per_kind(
            Kind(KIND_STREAM_HISTORY), _byte_limit(KIND_STREAM_HISTORY))
        builder = (builder.notification_channel_size(NOTIFICATION_SLOTS)
                   .verify_subscriptions(True))
    return builder.relay_limits(limits).build()


def _refuse_unreadable(event: Event) -> None:
    """Raise ValueError for an event a relay's reader (_new_client) would drop
    unsaid, measured as its library does: the UTF-8 bytes of its JSON, and its
    tags."""
    size, tags = len(event.as_json().encode()), len(event.tags())
    kind = event.kind().as_u16()
    if size > _byte_limit(kind):
        over = f"{size} bytes, and readers drop one over {_byte_limit(kind)}"
    elif tags > EVENT_TAG_LIMIT:
        over = f"{tags} tags, and readers drop one over {EVENT_TAG_LIMIT}"
    else:
        return
    raise ValueError(f"not sent: the event (kind {kind}) is {over}")


def _once(pairs: list) -> dict:
    """A JSON object's members, for json.loads; ValueError where a name is said
    twice."""
    members = dict(pairs)
    if len(members) != len(pairs):
        raise ValueError("a name said twice")
    return members


def _honest_frame(frame: str) -> bool:
    """Whether an honest direct link could have sent `frame`: MESSAGE_BYTE_LIMIT
    bytes at most; a JSON list with no name said twice; and, of an EVENT, three
    parts, the event an object whose tags are lists holding
    LINK_TAG_VALUE_LIMIT values at most. What cannot be read so is refused: the
    library reads more than NIP-01's forms, an event written as a list among
    them."""
    try:
        if len(frame) > MESSAGE_BYTE_LIMIT or len(frame.encode()) > MESSAGE_BYTE_LIMIT:
            return False
        message = json.loads(frame, object_pairs_hook=_once)
        if not isinstance(message, list):
            return False
        if message[0] != "EVENT":
            return True
        _, _, event = message
        tags = event["tags"]
        return (isinstance(tags, list) and all(isinstance(t, list) for t in tags)
                and sum(map(len, tags)) <= LINK_TAG_VALUE_LIMIT)
    except (ValueError, TypeError, KeyError, IndexError, RecursionError):
        return False


def _named(relay_urls: list[str]) -> str:
    """The relays as a message names them. A URL is whatever its lister wrote:
    one with a character that does not print is named by its repr."""
    return ", ".join(u if u.isprintable() else repr(u) for u in relay_urls)


def _d_tag(event: Event) -> str:
    """Return the event's `d` tag value, or '' if it has none."""
    for tag in event.tags():
        vec = tag.to_vec()
        if len(vec) >= 2 and vec[0] == "d":
            return vec[1]
    return ""


def _is_tombstone(event: Event) -> bool:
    """True when the event carries ["status", "deleted"] (a tag with more after it counts, as the app reads it)."""
    return any(t.to_vec()[:2] == ["status", "deleted"] for t in event.tags())


def _queue_budget() -> int:
    """What the unread inbound events of the whole process may weigh (_weight):
    1/32 of the memory it may use, 32 MiB at least. That memory is the least
    of the machine's and its container's limit."""
    found = []
    try:
        found.append(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES"))
    except (AttributeError, ValueError, OSError):  # not Linux or macOS
        pass
    for path in ("/sys/fs/cgroup/memory.max",  # cgroup v2
                 "/sys/fs/cgroup/memory/memory.limit_in_bytes"):  # v1
        try:
            with open(path) as f:
                found.append(int(f.read()))
        except (OSError, ValueError):  # no such file, or no limit ("max")
            pass
    return max(32 * 1024 * 1024, min(found, default=0) // 32)


QUEUE_BYTE_BUDGET = _queue_budget()
# What one discovery may hold: 1/8 of the memory, 128 MiB at least. A listed
# announcement weighs what is kept of it (_kept_size), one not listed as the
# queues' events do (_weight). The largest catalog of a Satori relay on
# 2026-12-31, 35,373 announcements of which 34,814 are listed, weighs 64 MiB.
DISCOVERY_BYTE_BUDGET = 4 * QUEUE_BYTE_BUDGET


def _weight(item) -> int:
    """No less than what `item` holds in memory, read off its repr: 4 bytes a
    character (Python's widest), 96 for each of , : [ since each can be one
    more object, and 256 for each { since a dict is the largest of them.
    One nested too deep for repr() weighs more than the whole budget."""
    try:
        text = repr(item)
    except RecursionError:
        return QUEUE_BYTE_BUDGET + 1
    return (1024 + 4 * len(text) + 96 * sum(map(text.count, ",:["))
            + 256 * text.count("{"))


def _kept_size(item) -> int:
    """What `item`, a listed announcement's id, coordinate and listing, takes
    in memory: sys.getsizeof of it and of all it holds, but not an instance's
    field names, which are one copy for the whole process. A stream name that
    is not ASCII also weighs the UTF-8 copy a caller's database leaves on it
    (SQLite's, when the neuron asks it about each stream)."""
    size, stack = 0, [item]
    while stack:
        held = stack.pop()
        size += sys.getsizeof(held)
        if isinstance(held, dict):
            stack.extend(held)
            stack.extend(held.values())
        elif isinstance(held, (list, tuple)):
            stack.extend(held)
        elif isinstance(held, DatastreamMetadata):
            fields = held.__dict__
            size += sys.getsizeof(fields)
            stack.extend(fields.values())
            if not held.stream_name.isascii():
                size += len(held.stream_name.encode()) + 1
    return size


# Every queue of every client in this process: QUEUE_BYTE_BUDGET is theirs
# together. A neuron's clients can run on more than one thread, each with its
# own loop (start.py's publishNowSync and its like), and one queue's put drops
# from another's events, so _unread_lock is held to change any queue's.
_unread: "weakref.WeakSet[_InboundQueue]" = weakref.WeakSet()
_unread_lock = threading.Lock()


class DiscoveryCut(Exception):
    """A discovery came to DISCOVERY_BYTE_BUDGET with announcements unread.
    `datastreams` is what it had listed, newest first: a part of the relays'
    catalog, never to be read as the whole."""

    def __init__(self, relays: str, datastreams: list[DatastreamMetadata]):
        super().__init__(
            f"discovery on {relays} was cut short at {len(datastreams)} "
            f"streams: it holds {DISCOVERY_BYTE_BUDGET >> 20} MiB at most, "
            "and older announcements are left unread")
        self.datastreams = datastreams


class _Drops:
    """What is dropped, counted (`dropped`) and never silent: a warning says so
    when dropping begins, then one each DROP_WARN_EVERY while it goes on. `said`
    is the warning's text: it takes `of`, then how many since the last one and
    how many in all."""

    def __init__(self, said: str, *of: str):
        self.dropped = 0
        self._said, self._of = said, of
        self._told = 0  # how many of `dropped` a warning has said
        self._next_warning: asyncio.TimerHandle | None = None
        self._warning_loop: asyncio.AbstractEventLoop | None = None

    def _tell(self) -> None:
        """Warn now, unless a warning is due already."""
        # It is due on the loop it was set on, which may be that of a thread
        # that has since ended.
        if self._next_warning is None or self._warning_loop.is_closed():
            self._warn()

    def _warn(self, again: bool = True) -> None:
        """Say what was dropped since the last warning, if anything, and then
        (`again`) look once more in DROP_WARN_EVERY."""
        new, self._told = self.dropped - self._told, self.dropped
        self._next_warning = None
        if new:
            log.warning(self._said, *self._of, new, self.dropped)
            if again:
                self._warning_loop = asyncio.get_running_loop()
                self._next_warning = self._warning_loop.call_later(
                    DROP_WARN_EVERY, self._warn)

    def end(self) -> None:
        """For one that stops: say now what no warning has yet."""
        if self._next_warning is not None:
            self._next_warning.cancel()
        self._warn(again=False)


class LinkFrames(_Drops):
    """A direct link's frames from its peer: each is asked of this before the
    link's client is given it, and False is for one no honest link sends
    (_honest_frame), counted and warned of as `label`'s."""

    def __init__(self, label: str):
        super().__init__("direct link %s: dropped %d frames no honest link "
                         "sends (%d in all)", label)

    def __call__(self, frame: str) -> bool:
        if _honest_frame(frame):
            return True
        self.dropped += 1
        self._tell()
        return False


class _InboundQueue(_Drops, asyncio.Queue):
    """Inbound events of one kind, unread.

    All of these in the process weigh QUEUE_BYTE_BUDGET at most together. Past
    that the queue holding the most gives up its oldest, whoever sent them,
    until the rest fit, so a reader that far behind can lose events nothing
    later replaces, while a queue holding little loses none. One that alone
    is more (or too deep to weigh) is not kept, so put() never waits.
    What this queue lost is counted and warned of (_Drops).
    """

    def __init__(self, kind: str, relays: str):
        asyncio.Queue.__init__(self)
        _Drops.__init__(self, "unread %s queue (%s): dropped %d it could not "
                              "hold (%d in all)", kind, relays)
        self.kind = kind
        self._bytes = 0
        with _unread_lock:
            _unread.add(self)

    # asyncio.Queue's own hooks, as PriorityQueue overrides them

    def _put(self, item) -> None:
        weight = _weight(item)
        lost = set()
        with _unread_lock:
            if weight > QUEUE_BYTE_BUDGET:
                self.dropped += 1
                lost.add(self)
            else:
                self._queue.append((weight, item))
                self._bytes += weight
                queues = list(_unread)
                over = sum(q._bytes for q in queues) - QUEUE_BYTE_BUDGET
                while over > 0:
                    most = max(queues, key=lambda q: q._bytes)
                    gone = most._queue.popleft()[0]
                    most._bytes -= gone
                    most.dropped += 1
                    over -= gone
                    lost.add(most)
        for queue in lost:
            queue._tell()

    async def get(self):
        while True:
            try:
                return await super().get()
            except asyncio.QueueEmpty:
                pass  # another thread's put took the last one just now

    def _get(self):
        with _unread_lock:
            if not self._queue:
                raise asyncio.QueueEmpty
            weight, item = self._queue.popleft()
            self._bytes -= weight
        return item


class SatoriNostr:
    """Main client for Satori datastream pub/sub over Nostr.

    Provides high-level APIs for datastream providers and subscribers.

    Example (Provider):
        >>> config = SatoriNostrConfig(
        ...     keys="nsec1...",
        ...     relay_urls=["wss://relay.damus.io"]
        ... )
        >>> client = SatoriNostr(config)
        >>> await client.start()
        >>>
        >>> # Announce a datastream
        >>> metadata = DatastreamMetadata(...)
        >>> await client.announce_datastream(metadata)
        >>>
        >>> # Publish observations to paid subscribers
        >>> obs = DatastreamObservation(...)
        >>> await client.publish_observation(obs)
        >>>
        >>> # Monitor payments
        >>> async for payment in client.payments():
        ...     print(f"Payment received: {payment.amount_sats} sats")

    Example (Subscriber):
        >>> # Discover datastreams
        >>> streams = await client.discover_datastreams(tags=["bitcoin"])
        >>>
        >>> # Subscribe to a stream
        >>> await client.subscribe_datastream("btc-price", provider_pubkey)
        >>>
        >>> # Send payment for observation
        >>> await client.send_payment(provider_pubkey, "btc-price", seq_num=42, amount=10)
        >>>
        >>> # Receive observations
        >>> async for obs in client.observations():
        ...     print(obs.observation.value)
    """

    def __init__(self, config: SatoriNostrConfig):
        """Initialize SatoriNostr client.

        Args:
            config: Client configuration with keys and relays
        """
        self.config = config

        # Parse keys
        if config.keys.startswith("nsec"):
            self._keys = Keys.parse(config.keys)
        else:
            # Assume hex private key
            secret_key = SecretKey.parse(config.keys)
            self._keys = Keys(secret_key)

        # Initialize nostr-sdk client
        self._client: Optional[Client] = None

        # State management
        self._running = False
        self._dedupe = DedupeCache()

        # Track announced streams (for providers)
        self._announced_streams: dict[str, DatastreamMetadata] = {}

        # The created_at of our last event to each (kind, d); see _sign().
        self._slot_stamps: dict[tuple[int, str], int] = {}

        # Event queues for async iteration, bounded together (_InboundQueue)
        relays = _named(config.relay_urls)
        self._observation_queue: asyncio.Queue[InboundObservation] = (
            _InboundQueue("observation", relays))
        self._payment_queue: asyncio.Queue[InboundPayment] = (
            _InboundQueue("payment", relays))
        self._subscription_queue: asyncio.Queue[InboundSubscription] = (
            _InboundQueue("subscription", relays))
        self._access_request_queue: asyncio.Queue[InboundAccessRequest] = (
            _InboundQueue("access_request", relays))

        # Authors whose public events (observations)
        # this client follows; see set_followed_authors().
        self._followed = None
        # and the id of the request that asks for them, the how many-th (_follow)
        self._follow_id = FOLLOW_SUBSCRIPTION_ID
        self._follows = 0
        # one replacement of it at a time (_follow)
        self._follow_lock = asyncio.Lock()

        # A direct link's two ends (config.direct; see set_direct_hooks()):
        # where a setup message goes, and who is told of each public event
        # we sign. The setups in flight are held so they can be ended.
        self._on_signal = None
        self._record = None
        self._signal_tasks: set[asyncio.Task] = set()

        # Statistics
        self._stats = {
            "observations_sent": 0,
            "observations_received": 0,
            "payments_sent": 0,
            "payments_received": 0,
            "subscriptions_announced": 0,
        }

        # Background tasks
        self._listener_task: Optional[asyncio.Task] = None

    def pubkey(self) -> str:
        """Get the client's public key.

        Returns:
            Public key as hex string
        """
        return self._keys.public_key().to_hex()

    def _sign(self, builder: EventBuilder) -> Event:
        """Sign an EventBuilder with our keys: the one place signing happens.

        A relay keeps the latest event a (kind, author, d) and, of two with
        one created_at, the lower id (NIP-01). So an addressable event is
        stamped later than our last to its slot: the one we sent last is the
        one a relay keeps, however soon after the other.
        """
        author = self._keys.public_key()
        unsigned = builder.finalize_unsigned(author)
        kind = unsigned.kind().as_u16()
        if 30000 <= kind < 40000:
            slot = (kind, _d_tag(unsigned))
            now = unsigned.created_at().as_secs()
            stamp = max(now, self._slot_stamps.get(slot, 0) + 1)
            self._slot_stamps[slot] = stamp
            if stamp != now:
                unsigned = builder.custom_created_at(
                    Timestamp.from_secs(stamp)).finalize_unsigned(author)
        return self._keys.sign_event(unsigned)

    async def _fetch(self, filters: list[Filter], asked: int) -> list[Event]:
        """The events our relays hold for these filters, `asked` of them from
        each relay at most, so what is taken in is never more than was asked
        for. A relay's client is not given what a relay sends past the limit of
        a request of one filter (_new_client); past what several ask for, the
        fetch ends there and raises."""
        return await self._client.fetch_events(
            ReqTarget.auto(filters), timedelta(seconds=10),
            max_events=asked * len(self.config.relay_urls))

    async def _send(self, event: Event, public: bool = False):
        """Send a signed event to our relays: the one place one is sent. One no
        reader would take is refused (_refuse_unreadable), before the record
        hook sees a public one (set_direct_hooks)."""
        _refuse_unreadable(event)
        if public:
            self._record_public(event)
        return await self._client.send_event(event)

    async def _send_builder(self, builder: EventBuilder) -> Event:
        """Sign an EventBuilder with our keys and publish it.

        nostr-sdk 0.45 removed `Client.send_event_builder`, which used to do
        build-sign-send in one step using a signer held by the client. The
        client no longer holds one, so the steps are explicit here rather than
        repeated at every call site.

        Returns the SIGNED EVENT rather than the send result: 0.45's
        `SendEventOutput` exposes no id, and the id is what every caller
        actually wanted.
        """
        signed = self._sign(builder)
        await self._send(signed)
        return signed

    def set_direct_hooks(self, on_signal=None, record=None) -> None:
        """Hand a direct link's two ends to this client (config.direct).

        on_signal(event): each kind KIND_SIGNAL event addressed to us, as its
        NIP-01 dict, once (an async function). It runs as a task of its own, since
        a setup waits seconds for ICE and the observations behind it must not.
        record(event): each public event we sign (announcement, observation,
        relay list), as its NIP-01 dict, before it is sent: it is ours to serve
        over a link whether or not a relay takes it. A hook that raises is
        logged and the publish goes on.

        Replaces both; no argument takes both away.
        """
        self._on_signal = on_signal
        self._record = record

    def _record_public(self, signed: Event) -> None:
        if self._record is None:
            return
        try:
            self._record(json.loads(signed.as_json()))
        except Exception as e:
            log.warning("direct record hook failed: %s", e)

    def _dispatch_signal(self, event: Event) -> None:
        """Hand a setup message to the handler, as a task."""
        handler = self._on_signal
        if handler is None:
            return
        try:
            data = json.loads(event.as_json())
        except Exception:
            return
        task = asyncio.create_task(self._run_signal(handler, data))
        self._signal_tasks.add(task)
        task.add_done_callback(self._signal_tasks.discard)

    @staticmethod
    async def _run_signal(handler, data: dict) -> None:
        try:
            await handler(data)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("direct setup handler failed: %r", e)

    async def _send_public(self, builder: EventBuilder) -> Event | None:
        """As _send_builder, for the public events (announcement, observation,
        relay list): None when no relay accepted the event, a relay that is not
        connected among them. start() does not fail on a relay it cannot
        reach, so without this a publish to a dead relay read as sent.

        Every one we sign goes to the record hook (set_direct_hooks) first.
        """
        signed = self._sign(builder)
        output = await self._send(signed, public=True)
        return signed if output.success else None

    async def publish_event(self, event: dict) -> bool:
        """Send an event someone else signed (NIP-01 dict) to our relays, as it is.

        For a neuron's direct links: its Direct signs its own setup messages
        (kind 25050) and hands the signed dict here, since this client holds
        the relay connections. Nothing is signed or stamped, and the record
        hook does not see it. True when a relay accepted it.

        Raises:
            RuntimeError: If client not running
            ValueError: If no reader would take it (_refuse_unreadable), as
                from every call that publishes an event
        """
        if not self._running or not self._client:
            raise RuntimeError("Client not running")
        output = await self._send(Event.from_json(json.dumps(event)))
        return bool(output.success)

    async def is_connected(self) -> bool:
        """True when a relay of this client is connected right now."""
        if not self._client:
            return False
        relays = await self._client.relays()
        return any(r.status() == RelayStatus.CONNECTED for r in relays.values())

    def is_running(self) -> bool:
        """Check if client is currently running.

        Returns:
            True if running, False otherwise
        """
        return self._running

    async def start(self) -> None:
        """Start the client and connect to relays.

        Creates relay connections and starts background event processing.

        Raises:
            RuntimeError: If already running
        """
        if self._running:
            raise RuntimeError("Client is already running")

        # nostr-sdk 0.45 took the signer off the client: a Client is built
        # with no keys, `NostrSigner` became a protocol rather than a factory, and
        # `send_event_builder` is gone. Events are now built, signed with the
        # keys, and sent already-signed: see `_send_builder`.
        #
        # An idle Client of an earlier SatoriNostr is taken in preference to a
        # new one (see _idle_clients); popped, so no other SatoriNostr has it.
        pool = self._pool()
        self._client = pool.pop() if pool else _new_client(self.config.link)
        try:
            # Add relays
            for relay_url in self.config.relay_urls:
                await self._client.add_relay(RelayUrl.parse(relay_url))

            # Connect to relays and wait for connection.
            #
            # 0.45 folded `wait_for_connection(timeout)` into `connect(and_wait)`:
            # passing a duration connects AND waits, so the two calls became one.
            await self._client.connect(timedelta(seconds=5))

            # Open the notification stream before subscribing so no event that
            # arrives in between is missed, then subscribe here (not in the
            # listener task) so set_followed_authors() can never be overtaken
            # by the default subscription.
            notifications = self._client.notifications()
            await self._subscribe_defaults()
            self._listener_task = asyncio.create_task(
                self._event_listener(notifications))

            self._running = True
        except BaseException:
            # A start() that fails (or is cancelled) half way ends what it
            # began, as stop() does: stop() refuses a client that is not
            # running, so nobody else could give the Client back.
            try:
                await self._end()
            except Exception:
                log.debug("ending a start() that failed", exc_info=True)
            raise

    async def stop(self) -> None:
        """Stop the client and disconnect from relays.

        Raises:
            RuntimeError: If not running
        """
        if not self._running:
            raise RuntimeError("Client is not running")

        try:
            await self._end()
        finally:
            self._running = False

    def _pool(self) -> list:
        """The idle Clients of this client's sort."""
        return _idle_link_clients if self.config.link else _idle_clients

    async def _end(self) -> None:
        """End what start() began: the link setups in flight and the listener
        task, then the Client, which goes back to the pool (_idle_clients)
        instead of being let go of."""
        for task in list(self._signal_tasks):
            task.cancel()
        if self._signal_tasks:
            await asyncio.gather(*self._signal_tasks, return_exceptions=True)
        if self._listener_task:
            self._listener_task.cancel()
            try:
                await self._listener_task
            except asyncio.CancelledError:
                pass
            self._listener_task = None
        for queue in self._queues():
            queue.end()

        # Taken off this object first: from here on it is no one's but the
        # pool's, and a call that arrives meanwhile finds no client.
        client, self._client = self._client, None
        if client is None:
            return
        try:
            await client.unsubscribe_all()
            await client.remove_all_relays(True)
            # A Client keeps the events it has seen and does not deliver one
            # twice: wiped, so the next SatoriNostr to take it is told what
            # the relays have, and sees nothing of ours.
            await client.database().wipe()
        except BaseException:
            # Its state is not known, so it is not reused: it is let go of,
            # which is what happened to every Client before the pool.
            log.warning("a nostr-sdk Client could not be cleaned; not reused",
                        exc_info=True)
            raise
        self._pool().append(client)

    # ========================================================================
    # PROVIDER APIs
    # ========================================================================

    async def announce_datastream(self, metadata: DatastreamMetadata, deleted: bool = False) -> str | None:
        """Announce a datastream (provider).

        Publishes stream metadata as a kind 34600 event (public, discoverable).
        When deleted=True, publishes a tombstone that replaces the original
        announcement and signals to other nodes that this stream is gone.

        Args:
            metadata: Datastream metadata to announce
            deleted: If True, publish a tombstone (status=deleted) event

        Returns:
            Event ID of the announcement, or None when no relay accepted it

        Raises:
            RuntimeError: If client not running
        """
        if not self._running or not self._client:
            raise RuntimeError("Client not running")

        # Build tags for discovery
        tags = [
            Tag.parse(["d", metadata.stream_name]),  # Replaceable event identifier
            Tag.parse(["satori", "datastream"]),
        ]

        if deleted:
            tags.append(Tag.parse(["status", "deleted"]))
        else:
            # Add topic tags for discovery
            for tag in metadata.tags:
                tags.append(Tag.parse(["t", tag]))

            # Add stream topic tag
            tags.append(Tag.parse(["stream", compute_stream_topic_tag(metadata.stream_name)]))

            # Add source lineage tags if this stream predicts another
            if metadata.metadata:
                src_stream = metadata.metadata.get('source_stream_name')
                src_pubkey = metadata.metadata.get('source_provider_pubkey')
                if src_stream:
                    tags.append(Tag.parse(["source_stream", src_stream]))
                if src_pubkey:
                    tags.append(Tag.parse(["source_pubkey", src_pubkey]))

            # Add approval-gated tag for private streams
            if metadata.approval_required:
                tags.append(Tag.parse(["approval_required", "true"]))

            # We take direct links (never said of a tombstone: the stream is gone)
            if self.config.direct:
                tags.append(Tag.parse(list(DIRECT_TAG)))

        # Build event with metadata as content
        builder = EventBuilder(
            Kind(KIND_DATASTREAM_ANNOUNCE),
            metadata.to_json(),
        ).tags(tags)

        # Publish to relays
        output = await self._send_public(builder)
        if output is None:
            return None

        if not deleted:
            # Track announced stream
            self._announced_streams[metadata.stream_name] = metadata

        return output.id().to_hex()

    async def publish_relay_list(self, relay_urls: list[str]) -> str | None:
        """Publish a NIP-65 relay list metadata event (kind 10002).

        This is a replaceable event — each publication overwrites the
        previous one. Other clients and the central server can subscribe
        to kind 10002 events from this node's pubkey to discover which
        relays it uses.

        Args:
            relay_urls: List of relay WebSocket URLs to advertise.

        Returns:
            Event ID of the published relay list event. None when no relay accepted it.

        Raises:
            RuntimeError: If client not running.
        """
        if not self._running or not self._client:
            raise RuntimeError("Client not running")

        tags = [Tag.parse(["r", url]) for url in relay_urls]

        builder = EventBuilder(Kind(10002), "").tags(tags)
        output = await self._send_public(builder)
        return output.id().to_hex() if output else None

    async def publish_observation(
        self,
        observation: DatastreamObservation,
        stream_metadata: DatastreamMetadata
    ) -> list[str]:
        """Publish an observation (provider).

        A free stream: one public 34601 with the observation. A paid stream:
        its public heartbeat (d=stream_name, seq and timestamp in tags, no
        value) on every observation; the value goes to each paying buyer
        with deliver_observation(), which the market decides.

        Args:
            observation: The observation to publish
            stream_metadata: Metadata about this stream (for pricing info)

        Returns:
            List of event IDs, empty when no relay accepted the event

        Raises:
            RuntimeError: If client not running
        """
        if not self._running or not self._client:
            raise RuntimeError("Client not running")

        stream_name = observation.stream_name
        seq_num = observation.seq_num

        event_ids = []
        obs_json = observation.to_json()

        if stream_metadata.price_per_obs == 0:
            # Free stream: broadcast a single event (not per-subscriber)
            content = obs_json
            if stream_metadata.encrypted:
                # Encrypted broadcast: encrypt with provider's own key
                content = encrypt_observation(
                    obs_json, self._keys.public_key(), self._keys)

            tags = [
                Tag.parse(["d", stream_name]),  # Replaceable: latest obs per stream
                Tag.parse(["stream", stream_name]),
                Tag.parse(["seq", str(seq_num)]),
                Tag.parse(["satori", "observation"]),
            ]

            builder = EventBuilder(
                Kind(KIND_DATASTREAM_DATA),
                content,
            ).tags(tags)

            output = await self._send_public(builder)
            if output is None:
                return []
            event_ids.append(output.id().to_hex())
            self._stats["observations_sent"] += 1
        else:
            # Paid stream: the public heartbeat, tags only, no value, so the
            # relay always has a fresh created_at for marketplace freshness.
            tags = [
                Tag.parse(["d", stream_name]),
                Tag.parse(["stream", stream_name]),
                Tag.parse(["seq", str(seq_num)]),
                Tag.parse(["timestamp", str(observation.timestamp)]),
                Tag.parse(["satori", "heartbeat"]),
            ]
            builder = EventBuilder(Kind(KIND_DATASTREAM_DATA), "").tags(tags)
            output = await self._send_public(builder)
            if output is None:
                return []
            event_ids.append(output.id().to_hex())

        return event_ids

    async def deliver_observation(
        self,
        observation: DatastreamObservation,
        subscriber_pubkey: str,
    ) -> str | None:
        """Deliver a paid stream's observation to one buyer (provider).

        One 34601 per buyer: d=<stream>:<buyer> (a relay keeps one event per
        d, so a shared d would leave only one buyer's), p=buyer, seq and
        timestamp in tags, and the value NIP-04 encrypted to the buyer.

        Returns the event ID when a relay took it, else None.
        """
        if not self._running or not self._client:
            raise RuntimeError("Client not running")
        stream_name = observation.stream_name
        encrypted_value = encrypt_observation(
            str(observation.value), PublicKey.parse(subscriber_pubkey),
            self._keys)
        tags = [
            Tag.parse(["d", f"{stream_name}:{subscriber_pubkey}"]),
            Tag.parse(["p", subscriber_pubkey]),
            Tag.parse(["stream", stream_name]),
            Tag.parse(["seq", str(observation.seq_num)]),
            Tag.parse(["timestamp", str(observation.timestamp)]),
            Tag.parse(["satori", "observation"]),
        ]
        builder = EventBuilder(
            Kind(KIND_DATASTREAM_DATA), encrypted_value).tags(tags)
        signed = self._sign(builder)
        output = await self._send(signed)
        if not output.success:
            return None
        self._stats["observations_sent"] += 1
        return signed.id().to_hex()

    # ========================================================================
    # SUBSCRIBER APIs
    # ========================================================================

    async def discover_datastreams(
        self,
        tags: list[str] | None = None,
        limit: int | None = 100
    ) -> list[DatastreamMetadata]:
        """Discover available datastreams (subscriber).

        Queries relays for datastream announcements (kind 34600), paging
        backwards in time with `until`. Relays clamp each REQ to their own
        max limit (strfry `maxFilterLimit`, 500 on Satori relays), so a
        single REQ silently misses everything past the newest page.

        Args:
            tags: Optional list of tags to filter by
            limit: Maximum number of results (None = all of them)

        Returns:
            List of datastream metadata

        Raises:
            RuntimeError: If client not running
            DiscoveryCut: If there is more than one discovery may hold
                (DISCOVERY_BYTE_BUDGET); it carries what was listed
        """
        if not self._running or not self._client:
            raise RuntimeError("Client not running")

        held = 0  # the weight of all that was read
        seen_ids: set[str] = set()
        seen_coords: set[tuple[str, str]] = set()
        datastreams = []
        until = None
        stepped = False
        while True:
            filter_builder = Filter().kind(
                Kind(KIND_DATASTREAM_ANNOUNCE)).limit(DISCOVERY_PAGE_SIZE)
            if tags:
                for tag in tags:
                    filter_builder = filter_builder.hashtag(tag)
            if until is not None:
                filter_builder = filter_builder.until(Timestamp.from_secs(until))

            events = await self._fetch([filter_builder], DISCOVERY_PAGE_SIZE)
            new = [e for e in events if e.id().to_hex() not in seen_ids]
            if not new:
                # A page of only repeats means the boundary second is full;
                # step past it once, then stop.
                if until is None or stepped:
                    break
                until -= 1
                stepped = True
                continue
            stepped = False

            # Newest first, so the first event seen per (author, d) wins.
            new.sort(key=lambda e: e.created_at().as_secs(), reverse=True)
            for event in new:
                coord = (event.author().to_hex(), _d_tag(event))
                listed = None
                if coord not in seen_coords:
                    try:
                        # Skip events with status=deleted tag (tombstones)
                        if not _is_tombstone(event):
                            metadata = DatastreamMetadata.from_json(
                                event.content())
                            # The content is only what its author typed: a
                            # listing that names another publisher, or another
                            # stream than the one it is filed under, is forged
                            # (it could carry its own price and payee for
                            # somebody else's stream).
                            if (metadata.nostr_pubkey == coord[0]
                                    and metadata.stream_name == coord[1]):
                                listed = metadata
                    except Exception as e:
                        print(f"Error parsing datastream metadata: {e!r}")
                # Listed or not, its id and coordinate are remembered, and
                # the listing only if listed: a listed one weighs what is kept
                # of it. One not listed has its name never parsed, so that
                # weighs by its length alone: as that many plain characters,
                # whatever _weight would read into its marks.
                if listed:
                    held += _kept_size((event.id().to_hex(), coord, listed))
                else:
                    held += _weight((event.id().to_hex(),
                                     (coord[0], "x" * len(coord[1])), ""))
                if held > DISCOVERY_BYTE_BUDGET:
                    raise DiscoveryCut(
                        _named(self.config.relay_urls), datastreams)
                seen_ids.add(event.id().to_hex())
                seen_coords.add(coord)
                if listed:
                    datastreams.append(listed)
                    if limit and len(datastreams) >= limit:
                        return datastreams
            until = min(e.created_at().as_secs() for e in new)

        return datastreams

    def parse_observation_event(self, event: Event) -> InboundObservation | None:
        """Parse a kind 34601 event fetched from a relay.

        Returns None for heartbeats and for events this client can't decrypt.
        """
        try:
            sender_pubkey = event.author()
            content = event.content()
            # Empty content = heartbeat; no observation data to parse
            if not content:
                return None
            try:
                observation = DatastreamObservation.from_json(content)
            except Exception:
                obs_json = decrypt_observation(
                    content, sender_pubkey, self._keys)
                observation = DatastreamObservation.from_json(obs_json)
            return InboundObservation(
                stream_name=observation.stream_name,
                nostr_pubkey=sender_pubkey.to_hex(),
                observation=observation,
                event_id=event.id().to_hex(),
            )
        except Exception:
            return None

    async def _fetch_latest_by_coordinate(
        self, kind: int, pairs: list[tuple[str, str]]
    ) -> dict[tuple[str, str], Event]:
        """Fetch the newest event of `kind` for each (author, d-tag) pair.

        Builds one filter per author (authors=[a], identifiers=its names)
        and packs up to FILTER_CHUNK_SIZE filters into each REQ, instead
        of one REQ per stream.
        """
        if not self._running or not self._client:
            raise RuntimeError("Client not running")
        by_author: dict[str, list[str]] = {}
        for author, name in dict.fromkeys(pairs):
            by_author.setdefault(author, []).append(name)
        # One request holds filters up to FILTER_CHUNK_SIZE of them and
        # REQUEST_BYTE_LIMIT of text, whichever comes first.
        requests: list[list[Filter]] = [[]]
        asked = [0]  # of each request, the events its filters ask for
        size = 0
        for author, names in by_author.items():
            pubkey = PublicKey.parse(author)
            for i in range(0, len(names), DISCOVERY_PAGE_SIZE):
                chunk = names[i:i + DISCOVERY_PAGE_SIZE]
                cost = 150 + sum(len(name.encode()) + 3 for name in chunk)
                if requests[-1] and (
                        len(requests[-1]) >= FILTER_CHUNK_SIZE
                        or size + cost > REQUEST_BYTE_LIMIT):
                    requests.append([])
                    asked.append(0)
                    size = 0
                requests[-1].append(
                    Filter()
                    .kind(Kind(kind))
                    .authors([pubkey])
                    .identifiers(chunk)
                    .limit(len(chunk)))
                asked[-1] += len(chunk)
                size += cost
        wanted = set(pairs)
        latest: dict[tuple[str, str], Event] = {}
        for filters, most in zip(requests, asked):
            if not filters:
                continue
            events = await self._fetch(filters, most)
            for event in events:
                key = (event.author().to_hex(), _d_tag(event))
                if key not in wanted:
                    continue
                prev = latest.get(key)
                if (prev is None or event.created_at().as_secs()
                        > prev.created_at().as_secs()):
                    latest[key] = event
        return latest

    async def get_last_observation_events(
        self, pairs: list[tuple[str, str]]
    ) -> dict[tuple[str, str], Event]:
        """Latest observation event (kind 34601) per (provider_pubkey,
        stream_name), batched. Read `created_at` for freshness (works for
        paid streams too) or pass the event to parse_observation_event()."""
        return await self._fetch_latest_by_coordinate(
            KIND_DATASTREAM_DATA, pairs)

    async def find_direct_providers(
        self, pairs: list[tuple[str, str]]
    ) -> set[str]:
        """The providers (hex pubkeys) among these (provider_pubkey,
        stream_name) pairs whose latest announcement of a stream carries
        DIRECT_TAG: they take direct links. The tag is read as the app reads it
        (a tag with more after it counts); a tombstone says nothing of links.
        """
        providers = set()
        latest = await self._fetch_latest_by_coordinate(
            KIND_DATASTREAM_ANNOUNCE, pairs)
        for (author, _), event in latest.items():
            if _is_tombstone(event):
                continue
            if any(t.to_vec()[:2] == list(DIRECT_TAG) for t in event.tags()):
                providers.add(author)
        return providers

    async def find_datastreams(
        self, pairs: list[tuple[str, str]]
    ) -> dict[tuple[str, str], DatastreamMetadata]:
        """Look up specific datastream announcements by (provider_pubkey,
        stream_name) without downloading the relay's whole catalog.
        Tombstoned streams are omitted."""
        found = {}
        latest = await self._fetch_latest_by_coordinate(
            KIND_DATASTREAM_ANNOUNCE, pairs)
        for key, event in latest.items():
            try:
                if _is_tombstone(event):
                    continue
                found[key] = DatastreamMetadata.from_json(event.content())
            except Exception as e:
                print(f"Error parsing datastream metadata: {e!r}")
        return found

    async def publish_stream_history(self, d: str, content: str) -> str | None:
        """Publish one event of a stream's history (KIND_STREAM_HISTORY),
        which a relay stores and keeps the latest of: the stream's index
        (d = the stream's name, content pack_history_index) or one piece
        (d = name:window_seconds:window_number, content pack_history).
        Returns the event id, None when no relay took it."""
        builder = EventBuilder(Kind(KIND_STREAM_HISTORY), content).tags(
            [Tag.parse(["d", d])])
        signed = await self._send_public(builder)
        return signed.id().to_hex() if signed is not None else None

    async def get_stream_history(self, author: str, ds: list[str]) -> dict[str, str]:
        """The stored history events (KIND_STREAM_HISTORY) of `author` with
        these d tags, as {d: content}: indexes and pieces alike, read with
        unpack_history_index and unpack_history.

        Only what the relay sent in time is returned (one request, 10 s):
        a d that is missing was not received, which does not say the relay
        lacks it. An event that `author` did not sign is left out, so the
        content can be trusted as the publisher's whichever relay sent it."""
        events = await self._fetch_latest_by_coordinate(
            KIND_STREAM_HISTORY, [(author, d) for d in ds])
        history = {}
        for (_, d), event in events.items():
            try:
                signed = event.verify()
            except Exception:
                signed = False
            if signed:
                history[d] = event.content()
        return history

    async def subscribe_datastream(
        self,
        stream_name: str,
        provider_pubkey: str,
        payment_channel: dict | None = None
    ) -> str:
        """Subscribe to a datastream (subscriber).

        Publishes a subscription announcement (kind 34602, public).

        Args:
            stream_name: Stream identifier to subscribe to
            provider_pubkey: Provider's public key (hex)
            payment_channel: A paid stream's channel on Base:
                {chain, contract, id, binding}

        Returns:
            Event ID of the subscription announcement

        Raises:
            RuntimeError: If client not running
        """
        if not self._running or not self._client:
            raise RuntimeError("Client not running")

        # Create subscription announcement
        sub = SubscriptionAnnouncement(
            subscriber_pubkey=self.pubkey(),
            stream_name=stream_name,
            nostr_pubkey=provider_pubkey,
            timestamp=int(time.time()),
            payment_channel=payment_channel,
        )

        # Build tags
        tags = [
            # A slot a provider's stream: a relay keeps one event a (kind,
            # author, d), and two providers may each have a stream of one name.
            Tag.parse(["d", f"{stream_name}:{provider_pubkey}"]),
            Tag.parse(["p", provider_pubkey]),  # Tag provider
            Tag.parse(["stream", stream_name]),
            Tag.parse(["satori", "subscription"]),
        ]

        # Publish announcement
        builder = EventBuilder(
            Kind(KIND_SUBSCRIPTION_ANNOUNCE),
            sub.to_json(),
        ).tags(tags)

        output = await self._send_builder(builder)

        # Update statistics
        self._stats["subscriptions_announced"] += 1

        return output.id().to_hex()

    async def request_access(
        self,
        stream_name: str,
        producer_pubkey: str,
        message: str = '',
    ) -> str:
        """Request access to an approval-gated stream (subscriber).

        Sends an encrypted DM (kind 34609, NIP-04) directly to the producer.
        Not broadcast publicly — only the producer can decrypt it.

        Args:
            stream_name: Stream to request access to
            producer_pubkey: Producer's Nostr pubkey (hex)
            message: Optional message to the producer

        Returns:
            Event ID

        Raises:
            RuntimeError: If client not running
        """
        if not self._running or not self._client:
            raise RuntimeError("Client not running")

        req = AccessRequest(
            stream_name=stream_name,
            requester_pubkey=self.pubkey(),
            producer_pubkey=producer_pubkey,
            message=message,
            timestamp=int(time.time()),
        )

        producer_pk = PublicKey.parse(producer_pubkey)
        encrypted = encrypt_json(req.to_json(), producer_pk, self._keys)

        tags = [
            # A slot a producer's stream.
            Tag.parse(["d", f"{stream_name}:{producer_pubkey}"]),
            Tag.parse(["p", producer_pubkey]),
            Tag.parse(["s", stream_name]),
            Tag.parse(["satori", "access_request"]),
        ]

        builder = EventBuilder(Kind(KIND_ACCESS_REQUEST), encrypted).tags(tags)
        output = await self._send_builder(builder)
        return output.id().to_hex()

    async def incoming_access_requests(self) -> AsyncIterator['InboundAccessRequest']:
        """Receive incoming access requests (producer).

        Yields InboundAccessRequest as subscribers request access.
        """
        while True:
            try:
                req = await asyncio.wait_for(
                    self._access_request_queue.get(), timeout=1.0)
                yield req
            except asyncio.TimeoutError:
                continue

    async def send_payment(
        self,
        provider_pubkey: str,
        stream_name: str,
        seq_num: int,
        amount_sats: int,
        voucher: dict | None = None
    ) -> str:
        """Send payment notification to provider (subscriber).

        Sends encrypted DM (kind 34603) to provider.

        Args:
            provider_pubkey: Provider's public key (hex)
            stream_name: Stream identifier
            seq_num: Observation sequence number being paid for
            amount_sats: Payment amount in satoshis (the price)
            voucher: The alias's cumulative voucher on the channel:
                {channel, cumulative (wei, decimal string), signature}

        Returns:
            Event ID of the payment notification

        Raises:
            RuntimeError: If client not running
        """
        if not self._running or not self._client:
            raise RuntimeError("Client not running")

        # Create payment notification
        payment = PaymentNotification(
            from_pubkey=self.pubkey(),
            to_pubkey=provider_pubkey,
            stream_name=stream_name,
            seq_num=seq_num,
            amount_sats=amount_sats,
            timestamp=int(time.time()),
            voucher=voucher,
        )

        # Encrypt for provider
        payment_json = payment.to_json()
        recipient_pubkey = PublicKey.parse(provider_pubkey)
        encrypted = encrypt_payment(payment_json, recipient_pubkey, self._keys)

        # Build tags
        tags = [
            # The latest payment to a provider's stream, as its subscription.
            Tag.parse(["d", f"{stream_name}:{provider_pubkey}"]),
            Tag.parse(["p", provider_pubkey]),
            Tag.parse(["stream", stream_name]),
            Tag.parse(["seq", str(seq_num)]),
        ]

        # Send encrypted payment notification
        builder = EventBuilder(
            Kind(KIND_PAYMENT),
            encrypted,
        ).tags(tags)

        output = await self._send_builder(builder)

        # Update statistics
        self._stats["payments_sent"] += 1

        return output.id().to_hex()

    # ========================================================================
    # CONSUMER APIs (async iteration)
    # ========================================================================

    async def observations(self) -> AsyncIterator[InboundObservation]:
        """Receive observations from subscribed datastreams (subscriber).

        Yields:
            InboundObservation instances as they arrive

        Raises:
            RuntimeError: If client not running
        """
        if not self._running:
            raise RuntimeError("Client not running")

        while self._running:
            try:
                obs = await asyncio.wait_for(self._observation_queue.get(), timeout=1.0)
                yield obs
            except asyncio.TimeoutError:
                continue

    async def payments(self) -> AsyncIterator[InboundPayment]:
        """Receive payment notifications (provider).

        Yields:
            InboundPayment instances as they arrive

        Raises:
            RuntimeError: If client not running
        """
        if not self._running:
            raise RuntimeError("Client not running")

        while self._running:
            try:
                payment = await asyncio.wait_for(self._payment_queue.get(), timeout=1.0)
                yield payment
            except asyncio.TimeoutError:
                continue

    async def subscriptions(self) -> AsyncIterator[InboundSubscription]:
        """Receive subscriptions and unsubscriptions to our streams (provider).

        Yields:
            InboundSubscription instances as they arrive

        Raises:
            RuntimeError: If client not running
        """
        if not self._running:
            raise RuntimeError("Client not running")

        while self._running:
            try:
                sub = await asyncio.wait_for(
                    self._subscription_queue.get(), timeout=1.0)
                yield sub
            except asyncio.TimeoutError:
                continue

    # ========================================================================
    # UTILITY APIs
    # ========================================================================

    def list_announced_streams(self) -> list[DatastreamMetadata]:
        """List all datastreams announced by this client.

        Returns:
            List of announced datastream metadata
        """
        return list(self._announced_streams.values())

    async def unsubscribe_datastream(self, stream_name: str, provider_pubkey: str) -> str:
        """Unsubscribe from a datastream.

        Publishes an unsubscription announcement (kind 34602 with unsubscribe tag).

        Args:
            stream_name: Stream identifier to unsubscribe from
            provider_pubkey: Provider's public key (hex)

        Returns:
            Event ID of the unsubscription announcement

        Raises:
            RuntimeError: If client not running
        """
        if not self._running or not self._client:
            raise RuntimeError("Client not running")

        # Create unsubscription announcement
        unsub = SubscriptionAnnouncement(
            subscriber_pubkey=self.pubkey(),
            stream_name=stream_name,
            nostr_pubkey=provider_pubkey,
            timestamp=int(time.time()),
            payment_channel=None,
        )

        # Build tags with unsubscribe marker
        tags = [
            # Its subscription's d: it takes that one's place at a relay.
            Tag.parse(["d", f"{stream_name}:{provider_pubkey}"]),
            Tag.parse(["p", provider_pubkey]),
            Tag.parse(["stream", stream_name]),
            Tag.parse(["action", "unsubscribe"]),  # Mark as unsubscribe
            Tag.parse(["satori", "unsubscription"]),
        ]

        # Publish announcement
        builder = EventBuilder(
            Kind(KIND_SUBSCRIPTION_ANNOUNCE),
            unsub.to_json(),
        ).tags(tags)

        output = await self._send_builder(builder)

        return output.id().to_hex()

    def get_statistics(self) -> dict[str, int]:
        """Get client statistics.

        Returns:
            Dictionary with statistics:
            - observations_sent: Number of observations published
            - observations_received: Number of observations received
            - payments_sent: Number of payments sent
            - payments_received: Number of payments received
            - subscriptions_announced: Number of subscriptions announced
            - observations_dropped, payments_dropped, subscriptions_dropped,
              access_requests_dropped: inbound events dropped unread, the
              process having no room for them (_InboundQueue)
        """
        return self._stats | {f"{q.kind}s_dropped": q.dropped
                              for q in self._queues()}

    def _queues(self) -> tuple[_InboundQueue, ...]:
        return (self._observation_queue, self._payment_queue,
                self._subscription_queue, self._access_request_queue)

    # ========================================================================
    # INTERNAL - Event Processing
    # ========================================================================

    async def set_followed_authors(self, pubkeys: list[str]) -> None:
        """Follow public events from these authors: observations (34601).

        Pass the providers we subscribe to. Replaces the previous set; an
        empty list stops following.
        """
        if not self._running or not self._client:
            raise RuntimeError("Client not running")
        pubkeys = sorted(set(pubkeys))
        await self._follow(("authors", pubkeys), [
            Filter()
            .kind(Kind(KIND_DATASTREAM_DATA))
            .authors([PublicKey.parse(p)
                      for p in pubkeys[i:i + FILTER_CHUNK_SIZE]])
            for i in range(0, len(pubkeys), FILTER_CHUNK_SIZE)
        ])

    async def set_followed_streams(
        self,
        streams: list[tuple[str, str]],
    ) -> None:
        """Follow these streams only: `streams` is (author pubkey, stream
        name) pairs, and the relay sends their observations (34601,
        d=stream_name) and nothing else the author publishes.
        set_followed_authors() gets every stream of an author, which for one
        with a thousand streams is a thousand values for each one wanted.

        Replaces the previous set; nothing to follow stops it.
        """
        if not self._running or not self._client:
            raise RuntimeError("Client not running")
        streams = sorted(set(streams))
        names: dict[str, list[str]] = {}
        for author, name in streams:
            names.setdefault(author, []).append(name)
        filters = [
            Filter()
            .kind(Kind(KIND_DATASTREAM_DATA))
            .authors([PublicKey.parse(author)])
            .identifiers(chunk[i:i + FILTER_CHUNK_SIZE])
            for author, chunk in names.items()
            for i in range(0, len(chunk), FILTER_CHUNK_SIZE)
        ]
        if len(filters) > FILTER_CHUNK_SIZE:
            # More filters than a relay takes in one request (one per
            # author): follow the authors whole, as before, rather than
            # have the relay refuse the request and send nothing.
            await self.set_followed_authors(list(names))
            return
        await self._follow(("streams", streams), filters)

    async def set_followed_names(
        self,
        names: list[str],
        since: int | None = None,
    ) -> None:
        """Follow every author's observations (34601) of streams with these
        names: for a reader that knows the names and not the authors, as
        central reading every neuron's `<stream>_pred`. `since` (unix
        seconds) leaves out the values a relay stored before it. Replaces the
        previous set; nothing to follow stops it.
        """
        if not self._running or not self._client:
            raise RuntimeError("Client not running")
        names = sorted(set(names))
        filters = []
        for i in range(0, len(names), FILTER_CHUNK_SIZE):
            f = Filter().kind(Kind(KIND_DATASTREAM_DATA)).identifiers(
                names[i:i + FILTER_CHUNK_SIZE])
            if since is not None:
                f = f.since(Timestamp.from_secs(int(since)))
            filters.append(f)
        await self._follow(("names", names, since), filters)

    async def _follow(self, followed, filters: list) -> None:
        """Replace the public subscription, unless it already is `followed`
        (a new request makes the relay send every stored value again).

        Calls made at once take their turns, in order: each closes the request
        the one before it made, and the last one's stands."""
        async with self._follow_lock:
            if followed == self._followed:
                return
            self._followed = None  # if the request below fails, the next call tries again
            try:
                await self._client.unsubscribe(self._follow_id)
            except Exception:
                pass  # nothing to close yet
            if filters:
                # Named anew each time: a relay may answer our CLOSE with
                # CLOSED, which would end the new request too were the two
                # named alike, and every value of it would then be refused
                # (_new_client).
                self._follows += 1
                self._follow_id = f"{FOLLOW_SUBSCRIPTION_ID}-{self._follows}"
                await self._client.subscribe(
                    ReqTarget.auto(filters), id=self._follow_id)
            self._followed = followed

    async def _subscribe_defaults(self) -> None:
        """Subscribe to Satori events addressed to us (unless
        config.follow_addressed is off), plus (until set_followed_authors() or
        set_followed_streams() narrows it, and unless config.follow_public is
        off) all public observations."""
        if self.config.follow_addressed:
            # Events addressed to us carry our pubkey in a `p` tag.
            kinds = [
                KIND_DATASTREAM_DATA,
                KIND_SUBSCRIPTION_ANNOUNCE,
                KIND_PAYMENT,
                KIND_ACCESS_REQUEST,
            ]
            if self.config.direct:
                kinds.append(KIND_SIGNAL)
            personal_filter = Filter().kinds(
                [Kind(k) for k in kinds]).pubkey(self._keys.public_key())
            # 0.45 takes a ReqTarget rather than a bare Filter, so a subscription can
            # say WHICH relays it is for. `auto` keeps the previous behaviour: send
            # it to every connected relay.
            await self._client.subscribe(ReqTarget.auto([personal_filter]))
        # Public events (free observations) have no
        # `p` tag. Default: all of them, as before. Callers that know whom
        # they follow should narrow this with set_followed_authors() so the
        # connection doesn't pull the relay's whole observation firehose.
        if not self.config.follow_public:
            return
        public_filter = Filter().kind(Kind(KIND_DATASTREAM_DATA))
        await self._client.subscribe(
            ReqTarget.auto([public_filter]), id=self._follow_id)

    async def _event_listener(self, notifications) -> None:
        """Background task that drains incoming Nostr events."""
        # Drain the notification stream.
        #
        # nostr-sdk 0.45 replaced the push-style `handle_notifications(handler)`
        # and its `HandleNotification` base class with a pull-style stream:
        # `client.notifications()` yields `ClientNotification` variants and we
        # iterate them. The three values the old callback received
        # (relay_url, subscription_id, event) are the fields of NEW_EVENT, so
        # only the plumbing changed, not the information.
        try:
            while True:
                notification = await notifications.next()
                if notification is None:
                    break
                if notification.is_shutdown():
                    break
                if notification.is_new_event():
                    await self._handle_event(notification.event)
                # MESSAGE carries relay protocol traffic (OK/EOSE/NOTICE), which
                # this client does not act on. Ignored as before.
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"Error in event listener: {e!r}")

    async def _handle_event(self, event: Event) -> None:
        """Handle a received Nostr event.

        Args:
            event: Nostr event to process
        """
        # Check for duplicates
        event_id = event.id().to_hex()
        if self._dedupe.is_seen(event_id):
            return
        self._dedupe.mark_seen(event_id)

        kind = event.kind().as_u16()

        if kind == KIND_DATASTREAM_DATA:
            # Observation data (encrypted)
            await self._handle_observation_event(event)
        elif kind == KIND_PAYMENT:
            # Payment notification (encrypted)
            await self._handle_payment_event(event)
        elif kind == KIND_SUBSCRIPTION_ANNOUNCE:
            # Subscription announcement (public)
            await self._handle_subscription_event(event)
        elif kind == KIND_ACCESS_REQUEST:
            await self._handle_access_request_event(event)
        elif kind == KIND_SIGNAL:
            self._dispatch_signal(event)

    async def _handle_observation_event(self, event: Event) -> None:
        """Handle an observation data event (kind 34601).

        Free streams: content is plaintext JSON (full DatastreamObservation).
        Paid streams: metadata in plaintext tags, only value encrypted in content.
        Private streams (Ingest's): no p tag and the whole DatastreamObservation
        NIP-44 encrypted in content, to us, by its author.
        """
        try:
            sender_pubkey = event.author()
            content = event.content()

            # Empty content = legacy heartbeat, skip
            if not content:
                return

            tag_map = {}
            for tag in event.tags():
                vec = tag.to_vec()
                if len(vec) >= 2:
                    tag_map[vec[0]] = vec[1]

            # Try plaintext JSON first (free stream)
            paid = False
            try:
                observation = DatastreamObservation.from_json(content)
            except Exception:
                # Paid stream: encrypted for a specific recipient — skip if
                # the p tag doesn't match our own pubkey (e.g. we're the
                # publisher seeing our own event re-delivered by the relay)
                p_tag = tag_map.get("p", "")
                if p_tag and p_tag != self._keys.public_key().to_hex():
                    return
                if not p_tag and not is_nip04(content):
                    # A private stream (Ingest's, central ingest/SPEC.md part
                    # 3): NIP-44 from its author, no p tag, the whole
                    # DatastreamObservation inside. NIP-44 opens only for the
                    # author's key and ours, so another neuron's event fails
                    # here and is dropped. Not a purchase: paid stays False.
                    observation = DatastreamObservation.from_json(
                        decrypt_nip44(content, sender_pubkey, self._keys))
                else:
                    # Decrypt value, reconstruct from tags
                    stream_name = tag_map.get("stream") or tag_map.get("d", "")
                    seq_num = int(tag_map.get("seq", 0))
                    timestamp = int(tag_map.get("timestamp", 0))
                    if not stream_name:
                        return
                    value_str = decrypt_observation(content, sender_pubkey, self._keys)
                    observation = DatastreamObservation(
                        stream_name=stream_name,
                        timestamp=timestamp,
                        value=value_str,
                        seq_num=seq_num,
                    )
                    paid = p_tag == self._keys.public_key().to_hex()

            inbound = InboundObservation(
                stream_name=observation.stream_name,
                nostr_pubkey=sender_pubkey.to_hex(),
                observation=observation,
                event_id=event.id().to_hex(),
                paid=paid,
            )

            await self._observation_queue.put(inbound)
            self._stats["observations_received"] += 1

        except EncryptionError as e:
            print(f"Failed to decrypt observation: {e!r}")
        except Exception as e:
            print(f"Error handling observation event: {e!r}")

    async def _handle_payment_event(self, event: Event) -> None:
        """Handle a payment notification event (kind 34603)."""
        try:
            # Decrypt payment
            sender_pubkey = event.author()
            encrypted_content = event.content()

            payment_json = decrypt_payment(encrypted_content, sender_pubkey, self._keys)
            payment = PaymentNotification.from_json(payment_json)
            # Only the payer itself can say it paid.
            if payment.from_pubkey != sender_pubkey.to_hex():
                return

            # Create inbound payment
            inbound = InboundPayment(
                payment=payment,
                event_id=event.id().to_hex(),
            )

            # Queue for consumer
            await self._payment_queue.put(inbound)

            # Update statistics
            self._stats["payments_received"] += 1

        except EncryptionError as e:
            print(f"Failed to decrypt payment: {e!r}")
        except Exception as e:
            print(f"Error handling payment event: {e!r}")

    async def _handle_subscription_event(self, event: Event) -> None:
        """Handle a subscription announcement event (kind 34602).

        A (un)subscription to one of our streams, sent by the subscriber
        itself, is queued for subscriptions(); an action=unsubscribe tag
        marks an unsubscription.
        """
        try:
            # Check for unsubscribe action tag
            action = None
            for tag in event.tags():
                vec = tag.to_vec()
                if len(vec) >= 2 and vec[0] == 'action':
                    action = vec[1]
                    break

            # Parse subscription (public content)
            sub = SubscriptionAnnouncement.from_json(event.content())

            if (sub.nostr_pubkey == self.pubkey()
                    and sub.subscriber_pubkey == event.author().to_hex()):
                await self._subscription_queue.put(InboundSubscription(
                    subscription=sub,
                    unsubscribe=action == 'unsubscribe',
                    event_id=event.id().to_hex(),
                ))

        except Exception as e:
            print(f"Error handling subscription event: {e!r}")

    async def _handle_access_request_event(self, event: Event) -> None:
        """Handle an incoming access request (kind 34609, producer side).

        Only the producer can decrypt — others silently discard.
        """
        try:
            sender_pubkey = event.author()
            request_json = decrypt_json(
                event.content(), sender_pubkey, self._keys)
            access_request = AccessRequest.from_json(request_json)
            # Only the requester itself can ask for its access.
            if access_request.requester_pubkey != sender_pubkey.to_hex():
                return
            inbound = InboundAccessRequest(
                access_request=access_request,
                event_id=event.id().to_hex(),
            )
            await self._access_request_queue.put(inbound)
        except Exception:
            pass  # not the intended recipient — silently discard
