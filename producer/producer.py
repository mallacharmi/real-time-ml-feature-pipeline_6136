"""
Real-Time ML Feature Pipeline — Data Producer
==============================================
Simulates user interactions with content, including:
- Multiple user archetypes with realistic behavioural patterns
- Configurable late-event injection (≥5% by default)
- Accelerated simulation time
- Initial metadata seeding for the content-metadata compacted topic
"""

import json
import logging
import os
import random
import signal
import sys
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from typing import Optional

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# ──────────────────────────────────────────────
# Configuration (via environment variables)
# ──────────────────────────────────────────────
BOOTSTRAP_SERVERS = os.getenv("BOOTSTRAP_SERVERS", "kafka:9092")
USER_EVENTS_TOPIC = os.getenv("USER_EVENTS_TOPIC", "user-events")
CONTENT_METADATA_TOPIC = os.getenv("CONTENT_METADATA_TOPIC", "content-metadata")
LATE_EVENT_RATIO = float(os.getenv("LATE_EVENT_RATIO", "0.05"))   # 5% late
EVENTS_PER_SECOND = float(os.getenv("EVENTS_PER_SECOND", "2"))
TIME_ACCELERATION_FACTOR = int(os.getenv("TIME_ACCELERATION_FACTOR", "60"))

# ──────────────────────────────────────────────
# Logging
# ──────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PRODUCER] %(levelname)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger(__name__)


# ──────────────────────────────────────────────
# Data Models
# ──────────────────────────────────────────────
@dataclass
class ContentMetadata:
    content_id: str
    category: str
    creator_id: str
    publish_timestamp: str


@dataclass
class UserEvent:
    user_id: str
    content_id: str
    event_type: str
    dwell_time_ms: int
    timestamp: str


# ──────────────────────────────────────────────
# Static Content Catalogue
# ──────────────────────────────────────────────
CONTENT_CATALOGUE: list[ContentMetadata] = [
    ContentMetadata("content_1", "sports",         "creator_1", "2024-01-01T00:00:00Z"),
    ContentMetadata("content_2", "movies",         "creator_2", "2024-01-01T00:00:00Z"),
    ContentMetadata("content_3", "news",           "creator_3", "2024-01-01T00:00:00Z"),
    ContentMetadata("content_4", "sports",         "creator_1", "2024-01-01T00:00:00Z"),
    ContentMetadata("content_5", "technology",     "creator_4", "2024-01-01T00:00:00Z"),
    ContentMetadata("content_6", "music",          "creator_5", "2024-01-01T00:00:00Z"),
    ContentMetadata("content_7", "movies",         "creator_2", "2024-01-01T00:00:00Z"),
    ContentMetadata("content_8", "technology",     "creator_4", "2024-01-01T00:00:00Z"),
    ContentMetadata("content_9", "news",           "creator_3", "2024-01-01T00:00:00Z"),
    ContentMetadata("content_10", "music",         "creator_5", "2024-01-01T00:00:00Z"),
]

# ──────────────────────────────────────────────
# User Archetypes
# ──────────────────────────────────────────────
# Each archetype defines:
#   - preferred_categories  : weighted list of categories the user gravitates toward
#   - event_type_weights    : relative probability of each event type
#   - dwell_time_range_ms   : min/max dwell time in milliseconds
#   - events_per_burst      : how many events per "session"
USER_ARCHETYPES = {
    "binge_watcher": {
        "user_ids":             ["user_1", "user_2"],
        "preferred_categories": ["movies", "sports"],
        "event_type_weights":   {"view": 0.50, "click": 0.30, "like": 0.15, "share": 0.05},
        "dwell_time_range_ms":  (3000, 5000),
    },
    "news_scanner": {
        "user_ids":             ["user_3"],
        "preferred_categories": ["news", "technology"],
        "event_type_weights":   {"view": 0.65, "click": 0.25, "like": 0.07, "share": 0.03},
        "dwell_time_range_ms":  (300, 1500),
    },
    "music_fan": {
        "user_ids":             ["user_4"],
        "preferred_categories": ["music"],
        "event_type_weights":   {"view": 0.40, "click": 0.20, "like": 0.25, "share": 0.15},
        "dwell_time_range_ms":  (2000, 4500),
    },
    "sports_enthusiast": {
        "user_ids":             ["user_5"],
        "preferred_categories": ["sports", "news"],
        "event_type_weights":   {"view": 0.45, "click": 0.30, "like": 0.18, "share": 0.07},
        "dwell_time_range_ms":  (1500, 4000),
    },
}

# Flatten user → archetype lookup
USER_ARCHETYPE_MAP: dict[str, dict] = {}
for archetype in USER_ARCHETYPES.values():
    for uid in archetype["user_ids"]:
        USER_ARCHETYPE_MAP[uid] = archetype
ALL_USER_IDS = list(USER_ARCHETYPE_MAP.keys())

# Content id → category lookup (used for preference-weighted selection)
CONTENT_BY_CATEGORY: dict[str, list[ContentMetadata]] = {}
for c in CONTENT_CATALOGUE:
    CONTENT_BY_CATEGORY.setdefault(c.category, []).append(c)


# ──────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────
def _weighted_choice(weights: dict) -> str:
    keys = list(weights.keys())
    probs = list(weights.values())
    return random.choices(keys, weights=probs, k=1)[0]


def _pick_content_for_user(user_id: str) -> ContentMetadata:
    archetype = USER_ARCHETYPE_MAP[user_id]
    preferred = archetype["preferred_categories"]
    # 70% chance to choose from preferred category, 30% random
    if random.random() < 0.70:
        category = random.choice(preferred)
        candidates = CONTENT_BY_CATEGORY.get(category, CONTENT_CATALOGUE)
    else:
        candidates = CONTENT_CATALOGUE
    return random.choice(candidates)


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _timestamp_for_event(sim_clock: datetime, is_late: bool) -> str:
    """Return ISO-8601 timestamp, injecting synthetic lateness when required."""
    if is_late:
        # 35–90 seconds behind simulated clock
        delay_s = random.randint(35, 90)
        ts = sim_clock - timedelta(seconds=delay_s)
    else:
        ts = sim_clock
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


# ──────────────────────────────────────────────
# Kafka Producer Bootstrap
# ──────────────────────────────────────────────
def _create_kafka_producer() -> KafkaProducer:
    for attempt in range(1, 21):
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=5,
                max_block_ms=10_000,
            )
            log.info("Kafka producer connected on attempt %d.", attempt)
            return producer
        except NoBrokersAvailable:
            log.warning("Kafka not available (attempt %d/20). Retrying in 5s…", attempt)
            time.sleep(5)
    log.error("Failed to connect to Kafka after 20 attempts. Exiting.")
    sys.exit(1)


# ──────────────────────────────────────────────
# Seed Content Metadata
# ──────────────────────────────────────────────
def publish_content_metadata(producer: KafkaProducer) -> None:
    log.info("Seeding content-metadata topic (%d items)…", len(CONTENT_CATALOGUE))
    for item in CONTENT_CATALOGUE:
        payload = asdict(item)
        producer.send(
            CONTENT_METADATA_TOPIC,
            key=item.content_id,
            value=payload,
        )
    producer.flush()
    log.info("Content metadata published.")


# ──────────────────────────────────────────────
# Main Event Loop
# ──────────────────────────────────────────────
def run() -> None:
    producer = _create_kafka_producer()
    publish_content_metadata(producer)

    # Write healthcheck sentinel
    open("/tmp/producer.healthy", "w").close()

    sim_clock = datetime.now(timezone.utc)
    event_count = 0
    late_count = 0
    interval_s = 1.0 / max(EVENTS_PER_SECOND, 0.1)

    log.info(
        "Starting event loop — %.1f events/sec, %d× time acceleration, %.0f%% late",
        EVENTS_PER_SECOND,
        TIME_ACCELERATION_FACTOR,
        LATE_EVENT_RATIO * 100,
    )

    def _handle_shutdown(sig, frame):
        log.info("Shutdown signal received. Flushing producer…")
        producer.flush()
        producer.close()
        log.info("Producer closed. Total events: %d (%d late).", event_count, late_count)
        sys.exit(0)

    signal.signal(signal.SIGINT, _handle_shutdown)
    signal.signal(signal.SIGTERM, _handle_shutdown)

    while True:
        # Advance simulated clock by acceleration factor × real interval
        sim_clock += timedelta(seconds=interval_s * TIME_ACCELERATION_FACTOR)

        user_id = random.choice(ALL_USER_IDS)
        archetype = USER_ARCHETYPE_MAP[user_id]
        content = _pick_content_for_user(user_id)
        event_type = _weighted_choice(archetype["event_type_weights"])
        lo, hi = archetype["dwell_time_range_ms"]
        dwell_ms = random.randint(lo, hi)

        is_late = random.random() < LATE_EVENT_RATIO
        timestamp = _timestamp_for_event(sim_clock, is_late)

        event = UserEvent(
            user_id=user_id,
            content_id=content.content_id,
            event_type=event_type,
            dwell_time_ms=dwell_ms,
            timestamp=timestamp,
        )

        producer.send(USER_EVENTS_TOPIC, value=asdict(event))
        event_count += 1
        if is_late:
            late_count += 1

        if event_count % 50 == 0:
            producer.flush()
            log.info(
                "Events produced: %d (late: %d, %.1f%%) | sim_clock: %s",
                event_count,
                late_count,
                (late_count / event_count * 100),
                sim_clock.strftime("%Y-%m-%dT%H:%M:%SZ"),
            )

        time.sleep(interval_s)


if __name__ == "__main__":
    run()
