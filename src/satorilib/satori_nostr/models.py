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
from dataclasses import dataclass, asdict, fields
from typing import Any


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
        """Deserialize from JSON string."""
        return cls.from_dict(json.loads(json_str))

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
class ChannelCommitment:
    """A partial transaction published by the buyer (sender) for the seller to complete.

    Published as kind 34604 event (parameterized replaceable, d=p2sh_address).
    The relay keeps only the latest commitment per channel, replacing stale ones.
    Tagged with receiver_pubkey so the push delivery goes to the right party.

    Mirrors the Commitment object in Mantra's channel relay service.
    """
    p2sh_address: str           # Channel identifier (P2SH address of the 2-of-2 script)
    sender_pubkey: str          # Buyer's public key (hex)
    receiver_pubkey: str        # Seller's public key (hex)
    partial_tx_hex: str         # Half-signed transaction (hex-encoded)
    sender_sigs: list[str]      # Hex-encoded signatures, one per P2SH input
    pay_amount_sats: int        # Amount being paid to receiver this round
    remainder_sats: int         # Change back to the channel (for the next round)
    fee: int                    # Transaction fee in sats
    timestamp: int              # Unix timestamp when published
    stream_name: str = ''       # Which stream this payment is for

    def to_dict(self) -> dict[str, Any]:
        """Serialize to dictionary."""
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ChannelCommitment":
        # Tolerant to unknown keys so a producer adding fields (e.g. an
        # unmerged fetch_kind/fetch_t1/fetch_t2 experiment) doesn't break
        # consumers that haven't been upgraded yet.
        known = {f.name for f in fields(cls)}
        return cls(**{k: v for k, v in data.items() if k in known})

    def to_json(self) -> str:
        """Serialize to JSON string."""
        return json.dumps(self.to_dict())

    @classmethod
    def from_json(cls, json_str: str) -> "ChannelCommitment":
        """Deserialize from JSON string."""
        return cls.from_dict(json.loads(json_str))


@dataclass
class InboundCommitment:
    """A received channel commitment after parsing."""
    commitment: ChannelCommitment   # The commitment data
    event_id: str                   # Nostr event ID
    raw_event: dict[str, Any] | None = None  # Optional raw Nostr event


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
    # False: the subscription for events addressed to us leaves out the
    # Evrmore channel events (34604 to 34606) and bounty predictions (34608),
    # for a caller that reads none of them; unread they would pile up in
    # their queues.
    channels_and_bounties: bool = True


@dataclass
class ChannelOpen:
    """Channel open announcement published by the sender to inform the receiver.

    Published as kind 34605 event (parameterized replaceable, d=p2sh_address).
    Tagged with receiver_nostr_pubkey so Nostr pushes it to the right party.
    The receiver saves this to their DB so they can process future commitments.
    """
    p2sh_address: str       # Channel identifier
    sender_pubkey: str      # Sender's alias pubkey (hex)
    receiver_pubkey: str    # Receiver's alias pubkey (hex)
    redeem_script: str      # Hex-encoded P2SH redeem script
    funding_txid: str       # Funding transaction ID
    funding_vout: int       # Funding output index
    locked_sats: int        # Amount locked in the channel
    blocks: int | None      # CSV timeout in blocks (mutually exclusive with minutes)
    minutes: float | None   # CSV timeout in minutes (mutually exclusive with blocks)
    timestamp: int          # Unix timestamp when opened
    sender_nostr_pubkey: str = ''  # Sender's Nostr pubkey so receiver can notify them

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ChannelOpen":
        return cls(**data)

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def from_json(cls, json_str: str) -> "ChannelOpen":
        return cls.from_dict(json.loads(json_str))


@dataclass
class InboundChannelOpen:
    """A received channel open announcement after parsing."""
    channel_open: ChannelOpen
    event_id: str
    raw_event: dict[str, Any] | None = None


@dataclass
class ChannelSettlement:
    """Notification from receiver to sender after a channel claim.

    Published as kind 34606 event (parameterized replaceable, d=p2sh_address).
    Tagged with sender_nostr_pubkey so Nostr pushes it to the sender.
    Contains the new P2SH funding UTXO so sender can continue paying.
    If new_funding_vout == -1, the channel was fully drained (no change output).
    """
    p2sh_address: str       # Channel identifier
    claim_txid: str         # The broadcast claim tx
    new_funding_vout: int   # Output index of the P2SH change (-1 if fully drained)
    new_locked_sats: int    # New UTXO value (0 if fully drained)
    timestamp: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ChannelSettlement":
        return cls(**data)

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def from_json(cls, json_str: str) -> "ChannelSettlement":
        return cls.from_dict(json.loads(json_str))


@dataclass
class InboundChannelSettlement:
    """A received channel settlement notification after parsing."""
    settlement: ChannelSettlement
    event_id: str
    raw_event: dict[str, Any] | None = None


@dataclass
class BountyAnnouncement:
    """Public announcement of a prediction bounty hosted on a data stream.

    Published as kind 34607 event (parameterized replaceable,
    d=stream_name:stream_provider_pubkey:host_pubkey).

    Re-publishing replaces the previous announcement. Setting active=False
    (or publishing empty content) closes the bounty.

    pay_per_obs_sats is the total the host promises to pay per observation,
    distributed across predictors however the host chooses. paid_predictors
    and competing_predictors are intent metadata — social signals, not
    enforced constraints.
    """
    stream_name: str
    stream_provider_pubkey: str
    host_pubkey: str
    pay_per_obs_sats: int
    paid_predictors: int
    competing_predictors: int
    scoring_metric: str
    horizon: int
    active: bool
    timestamp: int
    scoring_params: dict[str, Any] | None = None

    def __post_init__(self):
        if self.scoring_params is None:
            self.scoring_params = {}

    def d_tag(self) -> str:
        return f'{self.stream_name}:{self.stream_provider_pubkey}:{self.host_pubkey}'

    def close(self) -> 'BountyAnnouncement':
        import dataclasses
        return dataclasses.replace(
            self, active=False, timestamp=self.timestamp + 1)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> 'BountyAnnouncement':
        return cls(**data)

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def from_json(cls, json_str: str) -> 'BountyAnnouncement':
        return cls.from_dict(json.loads(json_str))


def announcedAliasPubkey(metadata: dict[str, Any] | None) -> str | None:
    """The publisher's alias pubkey from a stream announcement's metadata.

    The current form names it alias_pubkey; an older neuron's announcement
    (they stay on the relays) names it wallet_pubkey (the same key).
    """
    metadata = metadata or {}
    if metadata.get('alias_pubkey'):
        return metadata['alias_pubkey']
    return metadata.get('wallet_pubkey')


def predictorAliasPubkey(content: dict[str, Any]) -> str | None:
    """The predictor's alias pubkey from a prediction submission's content.

    The current form names it predictor_alias_pubkey; an older neuron's
    submission names it predictor_wallet_pubkey (the same key).
    """
    if content.get('predictor_alias_pubkey'):
        return content['predictor_alias_pubkey']
    return content.get('predictor_wallet_pubkey')


@dataclass
class PredictionSubmission:
    """A prediction sent from a predictor to a bounty host.

    Sent as kind 34608 encrypted DM (NIP-04) directly to the host.
    Not broadcast publicly — only the host can read it.

    The stream is uniquely identified by (stream_name, stream_provider_pubkey).
    seq_num identifies which upcoming observation this predicts.
    """
    stream_name: str
    stream_provider_pubkey: str
    predictor_pubkey: str
    predictor_alias_pubkey: str
    seq_num: int
    predicted_value: float
    timestamp: int

    def stream_key(self) -> str:
        return f'{self.stream_name}:{self.stream_provider_pubkey}'

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> 'PredictionSubmission':
        known = {f.name for f in fields(cls)}
        values = {k: v for k, v in data.items() if k in known}
        values['predictor_alias_pubkey'] = predictorAliasPubkey(data)
        return cls(**values)

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def from_json(cls, json_str: str) -> 'PredictionSubmission':
        return cls.from_dict(json.loads(json_str))


@dataclass
class InboundPrediction:
    """A received prediction submission after parsing."""
    prediction: PredictionSubmission
    event_id: str
    raw_event: dict[str, Any] | None = None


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
KIND_CHANNEL_COMMITMENT = 34604     # Channel commitment (parameterized replaceable, d=p2sh_address — relay keeps latest per channel)
KIND_CHANNEL_OPEN = 34605           # Channel open announcement (parameterized replaceable, d=p2sh_address — informs receiver)
KIND_CHANNEL_SETTLED = 34606        # Channel settlement notification (parameterized replaceable, d=p2sh_address — informs sender)
KIND_BOUNTY_ANNOUNCE = 34607        # Bounty announcement (parameterized replaceable, d=stream_name:provider_pubkey:host_pubkey)
KIND_PREDICTION = 34608             # Prediction submission (encrypted DM from predictor to host; parameterized replaceable, d=its bounty's: a relay keeps a predictor's latest per bounty)
KIND_ACCESS_REQUEST = 34609         # Access request (encrypted DM from subscriber to producer for approval-gated streams; parameterized replaceable, d=stream_name:producer_pubkey)
KIND_STREAM_HISTORY = 34610         # A stream's past, stored on relays by its publisher (parameterized replaceable). d=stream_name: the index, {piece d: its row count}. d=stream_name:window_seconds:window_number: one piece, its rows packed (pack_history)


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
