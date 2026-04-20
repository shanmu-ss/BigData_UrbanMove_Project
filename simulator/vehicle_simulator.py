"""
UrbanMove — Vehicle Telemetry Simulator
Generates realistic GPS + telemetry events for 50 simulated vehicles
and publishes them to Kafka topics.

Topics produced:
  - urbanmove.vehicle.telemetry  (one event per vehicle per tick)
  - urbanmove.traffic.events     (congestion snapshots per road segment)
"""

import json
import math
import os
import random
import time
import logging
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# ── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("urbanmove.simulator")

# ── Configuration (from env vars) ────────────────────────────────────────────
KAFKA_BOOTSTRAP    = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
VEHICLES_COUNT     = int(os.getenv("VEHICLES_COUNT", "50"))
EVENTS_PER_SECOND  = float(os.getenv("EVENTS_PER_SECOND", "10"))
CITY_LAT           = float(os.getenv("CITY_LAT", "40.7128"))   # NYC default
CITY_LON           = float(os.getenv("CITY_LON", "-74.0060"))

# ── Constants ─────────────────────────────────────────────────────────────────
VEHICLE_TOPIC  = "urbanmove.vehicle.telemetry"
TRAFFIC_TOPIC  = "urbanmove.traffic.events"

VEHICLE_TYPES  = ["bus", "taxi", "bike", "scooter", "tram"]
ROAD_SEGMENTS  = [f"SEG-{i:04d}" for i in range(1, 201)]
STATUSES       = ["active", "idle", "stopped", "maintenance"]

# ── Kafka Connect schema envelopes (required by JDBC Sink) ───────────────────
TELEMETRY_SCHEMA = {
    "type": "struct",
    "name": "vehicle_telemetry",
    "optional": False,
    "fields": [
        {"field": "vehicle_id",      "type": "string",  "optional": False},
        {"field": "vehicle_type",    "type": "string",  "optional": True},
        {"field": "timestamp",       "type": "string",  "optional": False},
        {"field": "latitude",        "type": "double",  "optional": True},
        {"field": "longitude",       "type": "double",  "optional": True},
        {"field": "speed_kmh",       "type": "double",  "optional": True},
        {"field": "heading_degrees", "type": "double",  "optional": True},
        {"field": "road_segment_id", "type": "string",  "optional": True},
        {"field": "status",          "type": "string",  "optional": True},
        {"field": "passenger_count", "type": "int32",   "optional": True},
        {"field": "battery_level",   "type": "double",  "optional": True},
        {"field": "engine_temp_c",   "type": "double",  "optional": True},
    ],
}

TRAFFIC_SCHEMA = {
    "type": "struct",
    "name": "traffic_event",
    "optional": False,
    "fields": [
        {"field": "segment_id",        "type": "string",  "optional": False},
        {"field": "timestamp",         "type": "string",  "optional": False},
        {"field": "congestion_score",  "type": "double",  "optional": True},
        {"field": "average_speed_kmh", "type": "double",  "optional": True},
        {"field": "vehicle_count",     "type": "int32",   "optional": True},
        {"field": "incident_detected", "type": "boolean", "optional": True},
    ],
}


# ── Kafka Producer ────────────────────────────────────────────────────────────
def build_producer(retries: int = 20) -> KafkaProducer:
    """Connect to Kafka with retry logic."""
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks="all",
                retries=3,
                linger_ms=10,
                batch_size=16384,
            )
            logger.info(f"Connected to Kafka at {KAFKA_BOOTSTRAP}")
            return producer
        except NoBrokersAvailable:
            logger.warning(f"Attempt {attempt}/{retries}: Kafka not reachable. Retrying in 5s…")
            time.sleep(5)
    raise RuntimeError("Could not connect to Kafka after all retries.")


# ── Vehicle Model ─────────────────────────────────────────────────────────────
class Vehicle:
    RADIUS_KM = 15  # city radius

    def __init__(self, vehicle_id: str):
        self.vehicle_id      = vehicle_id
        self.vehicle_type    = random.choice(VEHICLE_TYPES)
        self.lat, self.lon   = self._random_position()
        self.speed           = random.uniform(5, 50)
        self.heading         = random.uniform(0, 360)
        self.road_segment    = random.choice(ROAD_SEGMENTS)
        self.status          = "active"
        self.passenger_count = self._init_passengers()
        self.battery_level   = random.uniform(40, 100)
        self.engine_temp     = random.uniform(60, 85)

    # ── helpers ──────────────────────────────────────────────────────────────
    def _random_position(self):
        r = self.RADIUS_KM / 111.0
        return (
            round(CITY_LAT + random.uniform(-r, r), 6),
            round(CITY_LON + random.uniform(-r, r), 6),
        )

    def _init_passengers(self) -> int:
        if self.vehicle_type in ("bus", "tram"):
            return random.randint(0, 60)
        if self.vehicle_type == "taxi":
            return random.randint(0, 4)
        return 1

    # ── movement tick ─────────────────────────────────────────────────────────
    def move(self):
        # Vary speed realistically
        self.speed = max(0.0, min(90.0, self.speed + random.gauss(0, 3)))
        # Gradually drift heading
        self.heading = (self.heading + random.gauss(0, 5)) % 360

        # Compute displacement (~1 second of movement at current speed)
        dist_km = self.speed / 3600.0
        self.lat = round(self.lat + dist_km * math.cos(math.radians(self.heading)) / 111.0, 6)
        self.lon = round(self.lon + dist_km * math.sin(math.radians(self.heading)) / 111.0, 6)

        # Random road segment change (5% chance per tick)
        if random.random() < 0.05:
            self.road_segment = random.choice(ROAD_SEGMENTS)

        # Degrade / recharge battery slowly
        self.battery_level = max(5.0, min(100.0, self.battery_level - random.uniform(0, 0.05)))
        self.engine_temp   = max(60.0, min(110.0, self.engine_temp + random.gauss(0, 0.5)))

        # Status
        if self.speed < 1:
            self.status = "idle"
        elif self.engine_temp > 100:
            self.status = "maintenance"
        else:
            self.status = "active"

    # ── serialise ─────────────────────────────────────────────────────────────
    def telemetry_event(self) -> dict:
        return {
            "vehicle_id":      self.vehicle_id,
            "vehicle_type":    self.vehicle_type,
            "timestamp":       datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S+00:00"),
            "latitude":        self.lat,
            "longitude":       self.lon,
            "speed_kmh":       round(self.speed, 2),
            "heading_degrees": round(self.heading, 2),
            "road_segment_id": self.road_segment,
            "status":          self.status,
            "passenger_count": self.passenger_count,
            "battery_level":   round(self.battery_level, 1),
            "engine_temp_c":   round(self.engine_temp, 1),
        }

    def traffic_event(self) -> dict:
        congestion = max(0.0, round(1.0 - min(self.speed, 60) / 60.0, 3))
        return {
            "segment_id":        self.road_segment,
            "timestamp":         datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S+00:00"),
            "congestion_score":  congestion,
            "average_speed_kmh": round(self.speed, 2),
            "vehicle_count":     random.randint(1, 40),
            "incident_detected": random.random() < 0.02,
        }


# ── Main Loop ─────────────────────────────────────────────────────────────────
def main():
    logger.info(
        f"UrbanMove Simulator starting | "
        f"vehicles={VEHICLES_COUNT} | "
        f"rate={EVENTS_PER_SECOND} ev/s | "
        f"city=({CITY_LAT}, {CITY_LON})"
    )

    producer = build_producer()
    vehicles = [Vehicle(f"VH-{i:04d}") for i in range(1, VEHICLES_COUNT + 1)]

    interval = 1.0 / EVENTS_PER_SECOND
    tick = 0
    published = 0

    try:
        while True:
            loop_start = time.monotonic()

            vehicle = vehicles[tick % len(vehicles)]
            vehicle.move()

            # Always publish telemetry (wrapped in Kafka Connect schema envelope)
            producer.send(
                VEHICLE_TOPIC,
                key=vehicle.vehicle_id,
                value={"schema": TELEMETRY_SCHEMA, "payload": vehicle.telemetry_event()},
            )
            published += 1

            # Publish traffic event every 5th tick
            if tick % 5 == 0:
                producer.send(
                    TRAFFIC_TOPIC,
                    key=vehicle.road_segment,
                    value={"schema": TRAFFIC_SCHEMA, "payload": vehicle.traffic_event()},
                )
                published += 1

            # Log progress every 500 events
            if published % 500 == 0:
                logger.info(
                    f"Published {published:,} events | "
                    f"Latest: {vehicle.vehicle_id} @ "
                    f"({vehicle.lat}, {vehicle.lon}) "
                    f"speed={vehicle.speed:.1f} km/h"
                )

            tick += 1
            elapsed = time.monotonic() - loop_start
            time.sleep(max(0.0, interval - elapsed))

    except KeyboardInterrupt:
        logger.info("Simulator interrupted. Flushing producer…")
    finally:
        producer.flush(timeout=10)
        producer.close()
        logger.info(f"Simulator stopped. Total events published: {published:,}")


if __name__ == "__main__":
    main()
