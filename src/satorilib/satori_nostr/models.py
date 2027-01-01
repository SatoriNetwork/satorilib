"""Data models for Satori Nostr library.

Models for datastream pub/sub with micropayments over Nostr.
"""
import base64
import hashlib
import json
import math
import time
import uuid
import zlib
from dataclasses import dataclass, asdict
from typing import Any


# How deep a listing may nest: the object itself is 1, each dict or list inside
# it one more. The deepest of the 115,718 listings saved from seven relays on
# 2026-12-31 is 2; a priced one of the neuron's (metadata.market) is 3.
LISTING_DEPTH_LIMIT = 8


def _nests_past(value, levels: int) -> bool:
    """Whether `value` nests dicts and lists more than `levels` deep, itself
    counted. It calls itself `levels` deep at most, however deep `value` is."""
    if isinstance(value, dict):
        value = value.values()
    elif not isinstance(value, list):
        return False
    return not levels or any(_nests_past(v, levels - 1) for v in value)


@dataclass
class DatastreamMetadata:
    """Public metadata about a datastream.

    Published as kind 34600 event (plaintext, discoverable).
    """
    stream_name: str         # Human-readable unique name (e.g., "bitcoin-price", "weather-nyc")
    nostr_pubkey: str        # Provider's Nostr public key (hex) - signs events, enforces uniqueness
    name: str                # Human-readable display name
    description: str         # What this stream provides
    encrypted: bool          # Is data encrypted? (True for paid streams)
    price_per_obs: int       # Price in satoshis per observation (0 = free)
    created_at: int          # Unix timestamp when stream was first created
    cadence_seconds: int | None  # Expected seconds between observations (None = irregular)
    tags: list[str]          # Searchable tags (e.g., ["bitcoin", "price", "usd"])
    approval_required: bool = False  # If True, subscribers must request and receive approval before receiving data
    metadata: dict[str, Any] | None = None  # Optional: source info, lineage, alias pubkey, etc.

    def to_dict(self) -> dict[str, Any]:
        """Serialize to dictionary."""
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "DatastreamMetadata":
        """Deserialize from dictionary."""
        return cls(**data)

    def to_json(self) -> str:
        """Serialize to JSON string."""
        return json.dumps(self.to_dict())

    @classmethod
    def from_json(cls, json_str: str) -> "DatastreamMetadata":
        """Deserialize from JSON string.

        Raises:
            ValueError: If it is not JSON, or nests deeper than
                LISTING_DEPTH_LIMIT
        """
        data = json.loads(json_str)
        if _nests_past(data, LISTING_DEPTH_LIMIT):
            raise ValueError(
                f"a listing nests {LISTING_DEPTH_LIMIT} deep at most")
        return cls.from_dict(data)

    def is_likely_active(self, last_observation_time: int, max_staleness_multiplier: float = 1.5) -> bool:
        """Check if stream appears to be actively publishing.

        Args:
            last_observation_time: Unix timestamp of the last observation (from Nostr event)
            max_staleness_multiplier: How many cadence periods before considering stale
                                      (2.0 = allow up to 2x expected delay)

        Returns:
            True if stream appears active based on last observation timestamp

        Example:
            >>> # Stream publishes hourly, last observation 1.5 hours ago
            >>> last_obs_time = int(time.time()) - 5400  # 1.5 hours ago
            >>> metadata.cadence_seconds = 3600
            >>> metadata.is_likely_active(last_obs_time)  # True (within 1.5 * 3600 = 5400 seconds)
        """
        now = int(time.time())
        time_since_update = now - last_observation_time

        if self.cadence_seconds is None or self.cadence_seconds <= 0:
            # No cadence: always considered active
            return True
        else:
            # Regular cadence: check against expected cadence with tolerance
            max_delay = self.cadence_seconds * max_staleness_multiplier
            return time_since_update < max_delay

    @property
    def uuid(self) -> str:
        """Generate deterministic UUID from nostr_pubkey and stream_name.

        Uses UUID v5 (SHA-1 namespace) to create a reproducible identifier
        from the combination of Nostr publisher identity and stream name.

        The UUID is computed on-demand and not stored, ensuring:
        - Same (nostr_pubkey, stream_name) always produces same UUID
        - Compatibility with systems expecting UUIDs (databases, APIs)
        - No storage overhead

        Returns:
            UUID string in standard format (e.g., "550e8400-e29b-41d4-a716-446655440000")

        Example:
            >>> metadata = DatastreamMetadata(
            ...     stream_name="bitcoin-price",
            ...     nostr_pubkey="abc123",
            ...     # ... other fields
            ... )
            >>> uuid1 = metadata.uuid
            >>> uuid2 = metadata.uuid
            >>> assert uuid1 == uuid2  # Deterministic - always same
        """
        namespace = uuid.NAMESPACE_DNS
        identifier = f"{self.nostr_pubkey}:{self.stream_name}"
        return str(uuid.uuid5(namespace, identifier))


@dataclass
class DatastreamObservation:
    """A single data point in a datastream.

    Published as kind 34601 event (parameterized replaceable, relay keeps latest per stream).
    """
    stream_name: str         # Which stream this belongs to
    timestamp: int           # Observation time (Unix timestamp)
    value: Any               # The actual data (dict, number, string, list, etc.)
    seq_num: int             # Sequence number for ordering and payment tracking
    # A prediction of one of central's streams: the game type it is for
    # (central's games); None names none, and it is left out of the event.
    game: str | None = None
    # A prediction's 80% range, `[low, high]`: where the neuron expects the
    # value 8 times in 10 (the 10% and the 90% point), whatever the
    # game. None sends none, and it is left out of the event.
    range: list | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize to dictionary."""
        data = {
            "stream_name": self.stream_name,
            "timestamp": self.timestamp,
            "value": self.value,
            "seq_num": self.seq_num,
        }
        if self.game:
            data["game"] = self.game
        if self.range is not None:
            data["range"] = list(self.range)
        return data

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "DatastreamObservation":
        """Deserialize from dictionary."""
        return cls(
            stream_name=data["stream_name"],
            timestamp=data["timestamp"],
            value=data["value"],
            seq_num=data["seq_num"],
            game=data.get("game"),
            range=data.get("range"),
        )

    def to_json(self) -> str:
        """Serialize to JSON string."""
        return json.dumps(self.to_dict())

    @classmethod
    def from_json(cls, json_str: str) -> "DatastreamObservation":
        """Deserialize from JSON string."""
        return cls.from_dict(json.loads(json_str))


@dataclass
class SubscriptionAnnouncement:
    """Public announcement of a datastream subscription.

    Published as kind 34602 event (plaintext, for accountability).
    Lets everyone see who is subscribing to what streams.
    """
    subscriber_pubkey: str   # Who is subscribing (hex)
    stream_name: str         # What they're subscribing to
    nostr_pubkey: str        # Who provides the stream (hex)
    timestamp: int           # When subscription started (Unix timestamp)
    # A paid stream's channel on Base: {chain, contract, id, binding}, binding =
    # the buyer alias's EIP-191 signature of satori-market:v1:<id>:<buyer's Nostr pubkey>
    payment_channel: dict | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize to dictionary."""
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "SubscriptionAnnouncement":
        """Deserialize from dictionary."""
        return cls(**data)

    def to_json(self) -> str:
        """Serialize to JSON string."""
        return json.dumps(self.to_dict())

    @classmethod
    def from_json(cls, json_str: str) -> "SubscriptionAnnouncement":
        """Deserialize from JSON string."""
        return cls.from_dict(json.loads(json_str))


@dataclass
class PaymentNotification:
    """Payment notification from subscriber to provider.

    Published as kind 34603 event (encrypted DM to provider).
    Public metadata visible: stream_name, seq_num, timestamp
    Private: amount, the voucher
    """
    from_pubkey: str         # Subscriber's public key (hex)
    to_pubkey: str           # Provider's public key (hex)
    stream_name: str         # What stream this payment is for
    seq_num: int             # Which observation this payment covers
    amount_sats: int         # Payment amount in satoshis (10^-8 SATORI): the price
    timestamp: int           # When payment was sent (Unix timestamp)
    # The buyer alias's cumulative EIP-712 voucher on the channel:
    # {channel, cumulative (wei, decimal string), signature}
    voucher: dict | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize to dictionary."""
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "PaymentNotification":
        """Deserialize from dictionary."""
        return cls(**data)

    def to_json(self) -> str:
        """Serialize to JSON string."""
        return json.dumps(self.to_dict())

    @classmethod
    def from_json(cls, json_str: str) -> "PaymentNotification":
        """Deserialize from JSON string."""
        return cls.from_dict(json.loads(json_str))


@dataclass
class InboundObservation:
    """A received observation after decryption and parsing."""
    stream_name: str                    # Which stream it's from
    nostr_pubkey: str                   # Provider's public key (hex)
    observation: DatastreamObservation  # The actual observation data
    event_id: str                       # Nostr event ID
    raw_event: dict[str, Any] | None = None  # Optional raw Nostr event
    paid: bool = False                  # A paid stream's delivery to us (p = us, the value encrypted)


@dataclass
class InboundSubscription:
    """A subscription or unsubscription (kind 34602) to one of our streams,
    sent by the subscriber itself (the event's author)."""
    subscription: SubscriptionAnnouncement
    unsubscribe: bool
    event_id: str


@dataclass
class InboundPayment:
    """A received payment notification after decryption."""
    payment: PaymentNotification        # The payment data
    event_id: str                       # Nostr event ID
    raw_event: dict[str, Any] | None = None  # Optional raw Nostr event


@dataclass
class SatoriNostrConfig:
    """Configuration for SatoriNostr client."""

    # Required fields
    keys: str                           # nsec (bech32) or hex private key
    relay_urls: list[str]               # Relay URLs to connect to

    # Optional fields with defaults
    active_relay_timeout_ms: int = 8000  # Failover trigger timeout
    dedupe_db_path: str | None = None    # SQLite path for dedupe (None = in-memory)
    # False: start() opens no public subscription, so nothing public arrives
    # until set_followed_streams() or set_followed_authors() says what to
    # follow. True (the default) follows every public observation on the
    # relay from the first moment, which a caller then narrows.
    follow_public: bool = True
    # False: start() does not ask the relays for the events addressed to our
    # key (subscriptions, payments, access requests, paid observations, and
    # direct's setups), so none arrives. For a caller that reads none of them;
    # with follow_public off too, start() asks the relays for nothing.
    follow_addressed: bool = True
    # True: this client takes direct links (WebRTC between neurons, the
    # neuron's direct.py). Its announcements carry DIRECT_TAG, and kind
    # KIND_SIGNAL addressed to it, the setup of a link, is asked of the
    # relays and handed to the handler set_direct_hooks() was given. Off by
    # default: the tag promises a link, so only a caller that has a handler
    # says it.
    direct: bool = False
    # True: the client of a direct link, which reads one publisher's events
    # through it: its library holds a quarter as many of them unread (client.py's
    # LINK_NOTIFICATION_SLOTS).
    link: bool = False


def announcedAliasPubkey(metadata: dict[str, Any] | None) -> str | None:
    """The publisher's alias pubkey from a stream announcement's metadata.

    The current form names it alias_pubkey; an older neuron's announcement
    (they stay on the relays) names it wallet_pubkey (the same key).
    """
    metadata = metadata or {}
    if metadata.get('alias_pubkey'):
        return metadata['alias_pubkey']
    return metadata.get('wallet_pubkey')


@dataclass
class AccessRequest:
    """A request from a subscriber to access an approval-gated stream.

    Sent as kind 34609 encrypted DM (NIP-04) directly to the producer.
    Not broadcast publicly — only the producer can read it.
    """
    stream_name: str
    requester_pubkey: str        # Subscriber requesting access (hex)
    producer_pubkey: str         # Stream producer (hex)
    message: str = ''            # Optional message from requester
    timestamp: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> 'AccessRequest':
        return cls(**data)

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def from_json(cls, json_str: str) -> 'AccessRequest':
        return cls.from_dict(json.loads(json_str))


@dataclass
class InboundAccessRequest:
    """A received access request after decryption."""
    access_request: AccessRequest
    event_id: str
    raw_event: dict[str, Any] | None = None


# Event kind constants
KIND_DATASTREAM_ANNOUNCE = 34600    # Datastream metadata announcement (parameterized replaceable, d=stream_name)
KIND_DATASTREAM_DATA = 34601        # Observation data (parameterized replaceable, d=stream_name; a paid delivery d=stream_name:subscriber)
KIND_SUBSCRIPTION_ANNOUNCE = 34602  # Subscription announcement (parameterized replaceable, d=stream_name:provider_pubkey)
KIND_PAYMENT = 34603                # Payment notification (parameterized replaceable, d=stream_name:provider_pubkey)
KIND_ACCESS_REQUEST = 34609         # Access request (encrypted DM from subscriber to producer for approval-gated streams; parameterized replaceable, d=stream_name:producer_pubkey)
KIND_STREAM_HISTORY = 34610         # A stream's past, stored on relays by its publisher (parameterized replaceable). d=stream_name: the index, {piece d: its row count}. d=stream_name:window_seconds:window_number: one piece, its rows packed (pack_history)
KIND_SIGNAL = 25050                 # The setup of a direct link between neurons (ephemeral; NIP-04 content, p = the other end): an offer or an answer
# The tag an announcement carries when its author takes direct (WebRTC) links: the app's DIRECT_TAG (src/nostr/satori.js).
DIRECT_TAG = ("direct", "webrtc")


# Standard cadence values (in seconds)
CADENCE_REALTIME = 1       # Every second (high-frequency trading, sensors)
CADENCE_MINUTE = 60        # Every minute (active monitoring)
CADENCE_5MIN = 300         # Every 5 minutes (frequent updates)
CADENCE_HOURLY = 3600      # Every hour (recommended for most use cases)
CADENCE_DAILY = 86400      # Every day (sparse data, summaries)
CADENCE_WEEKLY = 604800    # Every week (reports, aggregations)
CADENCE_IRREGULAR = None   # No fixed schedule (event-driven, news, alerts)


HISTORY_MAX_UNPACKED = 4 * 1024 * 1024    # bytes a history piece may unpack to: a larger one is not read


def pack_history(rows) -> str:
    """The content of a history piece (KIND_STREAM_HISTORY): rows of
    (unix seconds, value), as JSON [[epoch, value], ...], zlib, base64
    (the format of satorilib.utils.compression.compress)."""
    plain = json.dumps([[epoch, value] for epoch, value in rows], separators=(',', ':'))
    return base64.b64encode(zlib.compress(plain.encode('utf-8'))).decode('ascii')


def unpack_history(content: str) -> list[tuple[float, float]]:
    """The rows of a history piece's content, as [(epoch, value), ...] in
    the order given. [] for anything that is not one: not packed, larger
    than HISTORY_MAX_UNPACKED, or with a row that is not two finite numbers."""
    try:
        unpacker = zlib.decompressobj()
        plain = unpacker.decompress(base64.b64decode(content, validate=True), HISTORY_MAX_UNPACKED)
        if unpacker.unconsumed_tail:
            return []
        rows = [(float(epoch), float(value)) for epoch, value in json.loads(plain)]
    except Exception:
        return []
    return rows if all(math.isfinite(e) and math.isfinite(v) for e, v in rows) else []


def pack_history_index(counts: dict) -> str:
    """The content of a stream's history index: {piece d: its row count}."""
    return json.dumps({str(d): int(n) for d, n in counts.items()}, sort_keys=True, separators=(',', ':'))


def unpack_history_index(content: str) -> dict[str, int]:
    """{piece d: its row count} of an index's content. {} for anything else."""
    try:
        counts = json.loads(content)
        return {str(d): int(n) for d, n in counts.items()} if isinstance(counts, dict) else {}
    except Exception:
        return {}


def compute_stream_topic_tag(stream_name: str) -> str:
    """Compute a standardized topic tag for a datastream.

    Used for filtering and discovery in Nostr relay queries.

    Args:
        stream_name: Stream name (e.g., "btc-price-usd")

    Returns:
        Topic tag string (e.g., "satori:stream:btc-price-usd")
    """
    return f"satori:stream:{stream_name}"
