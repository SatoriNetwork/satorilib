"""Satori Nostr - Datastream pub/sub with micropayments over Nostr."""

__version__ = "0.1.0"

from .client import DiscoveryCut, LinkFrames, SatoriNostr
from .models import (
    DatastreamMetadata,
    DatastreamObservation,
    SubscriptionAnnouncement,
    PaymentNotification,
    InboundObservation,
    InboundPayment,
    InboundSubscription,
    AccessRequest,
    InboundAccessRequest,
    SatoriNostrConfig,
    KIND_DATASTREAM_ANNOUNCE,
    KIND_DATASTREAM_DATA,
    KIND_SUBSCRIPTION_ANNOUNCE,
    KIND_PAYMENT,
    KIND_ACCESS_REQUEST,
    KIND_STREAM_HISTORY,
    KIND_SIGNAL,
    DIRECT_TAG,
    CADENCE_REALTIME,
    CADENCE_MINUTE,
    CADENCE_5MIN,
    CADENCE_HOURLY,
    CADENCE_DAILY,
    CADENCE_WEEKLY,
    CADENCE_IRREGULAR,
    compute_stream_topic_tag,
    pack_history,
    unpack_history,
    pack_history_index,
    unpack_history_index,
)
from .dedupe import DedupeCache
from .encryption import (
    encrypt_json,
    decrypt_json,
    encrypt_observation,
    decrypt_observation,
    encrypt_payment,
    decrypt_payment,
    EncryptionError,
)

__all__ = [
    # Main Client
    "SatoriNostr",
    "LinkFrames",
    "DiscoveryCut",

    # Models
    "DatastreamMetadata",
    "DatastreamObservation",
    "SubscriptionAnnouncement",
    "PaymentNotification",
    "InboundObservation",
    "InboundPayment",
    "InboundSubscription",
    "SatoriNostrConfig",

    # Access Request Models
    "AccessRequest",
    "InboundAccessRequest",

    # Event Kind Constants
    "KIND_DATASTREAM_ANNOUNCE",
    "KIND_DATASTREAM_DATA",
    "KIND_SUBSCRIPTION_ANNOUNCE",
    "KIND_PAYMENT",
    "KIND_SIGNAL",
    "DIRECT_TAG",
    "KIND_ACCESS_REQUEST",
    "KIND_STREAM_HISTORY",

    # Cadence Constants
    "CADENCE_REALTIME",
    "CADENCE_MINUTE",
    "CADENCE_5MIN",
    "CADENCE_HOURLY",
    "CADENCE_DAILY",
    "CADENCE_WEEKLY",
    "CADENCE_IRREGULAR",

    # Functions
    "compute_stream_topic_tag",
    "pack_history",
    "unpack_history",
    "pack_history_index",
    "unpack_history_index",

    # Utilities
    "DedupeCache",
    "encrypt_json",
    "decrypt_json",
    "encrypt_observation",
    "decrypt_observation",
    "encrypt_payment",
    "decrypt_payment",
    "EncryptionError",
]
