"""
UrbanMove — Alerts Stream Processor (Phase 2)

Consumes vehicle telemetry from Kafka, applies rule-based anomaly detection,
produces alerts back to Kafka, and caches live vehicle positions in Redis.
"""
import json
import os
import time
import logging
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable
import redis

# ── Config ───────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
REDIS_HOST      = os.getenv("REDIS_HOST", "redis")
REDIS_PORT      = int(os.getenv("REDIS_PORT", "6379"))
REDIS_PASSWORD  = os.getenv("REDIS_PASSWORD") or None  # None = no auth (VPC-secured Redis)

TELEMETRY_TOPIC = "urbanmove.vehicle.telemetry"
ALERTS_TOPIC    = "urbanmove.alerts"

SPEED_LIMIT       = float(os.getenv("SPEED_LIMIT_KMH", "80"))
TEMP_LIMIT        = float(os.getenv("TEMP_LIMIT_C", "100"))
LOW_BATTERY_PCT   = float(os.getenv("LOW_BATTERY_PCT", "15"))

# ── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("urbanmove.alerts")

# ── Kafka Connect schema envelope ────────────────────────────────────────────
ALERT_SCHEMA = {
    "type": "struct",
    "name": "alert_event",
    "optional": False,
    "fields": [
        {"field": "alert_type", "type": "string", "optional": False},
        {"field": "severity",   "type": "string", "optional": False},
        {"field": "segment_id", "type": "string", "optional": True},
        {"field": "vehicle_id", "type": "string", "optional": True},
        {"field": "message",    "type": "string", "optional": True},
    ],
}


def evaluate_rules(event: dict) -> list:
    """Apply anomaly rules — returns list of alert payloads."""
    alerts = []
    vid = event.get("vehicle_id")
    seg = event.get("road_segment_id")

    speed   = event.get("speed_kmh")      or 0
    temp    = event.get("engine_temp_c")  or 0
    battery = event.get("battery_level")  if event.get("battery_level") is not None else 100
    status  = event.get("status") or ""

    if speed > SPEED_LIMIT:
        alerts.append({
            "alert_type": "speeding", "severity": "warning",
            "segment_id": seg, "vehicle_id": vid,
            "message": f"Vehicle {vid} speeding at {speed:.1f} km/h on {seg}",
        })
    if temp > TEMP_LIMIT:
        alerts.append({
            "alert_type": "overheating", "severity": "critical",
            "segment_id": seg, "vehicle_id": vid,
            "message": f"Vehicle {vid} engine temp {temp:.1f}C",
        })
    if battery < LOW_BATTERY_PCT:
        alerts.append({
            "alert_type": "low_battery", "severity": "warning",
            "segment_id": seg, "vehicle_id": vid,
            "message": f"Vehicle {vid} battery at {battery:.1f}%",
        })
    if status == "maintenance":
        alerts.append({
            "alert_type": "maintenance", "severity": "info",
            "segment_id": seg, "vehicle_id": vid,
            "message": f"Vehicle {vid} flagged for maintenance",
        })
    return alerts


def update_redis(r: redis.Redis, event: dict):
    """Cache live vehicle position with 5-minute TTL."""
    vid = event.get("vehicle_id")
    if not vid:
        return
    key = f"fleet:live:{vid}"
    payload = {
        "vehicle_id":      vid,
        "latitude":        event.get("latitude"),
        "longitude":       event.get("longitude"),
        "speed_kmh":       event.get("speed_kmh"),
        "status":          event.get("status"),
        "road_segment_id": event.get("road_segment_id"),
        "battery_level":   event.get("battery_level"),
        "timestamp":       event.get("timestamp"),
    }
    r.setex(key, 300, json.dumps(payload))


def build_kafka_clients(retries: int = 20):
    for attempt in range(1, retries + 1):
        try:
            consumer = KafkaConsumer(
                TELEMETRY_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                auto_offset_reset="latest",
                enable_auto_commit=True,
                group_id="urbanmove-alerts-processor",
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            )
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: (k or "system").encode("utf-8"),
                acks="all",
                retries=3,
                linger_ms=10,
            )
            logger.info(f"Connected to Kafka at {KAFKA_BOOTSTRAP}")
            return consumer, producer
        except NoBrokersAvailable:
            logger.warning(f"Attempt {attempt}/{retries}: Kafka not reachable. Retrying in 5s…")
            time.sleep(5)
    raise RuntimeError("Could not connect to Kafka after all retries.")


def connect_redis(retries: int = 10):
    for attempt in range(1, retries + 1):
        try:
            r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT,
                            password=REDIS_PASSWORD, decode_responses=True)
            r.ping()
            logger.info(f"Connected to Redis at {REDIS_HOST}:{REDIS_PORT}")
            return r
        except Exception as e:
            logger.warning(f"Attempt {attempt}/{retries}: Redis not reachable ({e}). Retrying in 3s…")
            time.sleep(3)
    raise RuntimeError("Could not connect to Redis after all retries.")


def main():
    logger.info("UrbanMove Alerts Processor starting")
    consumer, producer = build_kafka_clients()
    r = connect_redis()

    processed = 0
    alerts_produced = 0

    for msg in consumer:
        try:
            # Messages from simulator carry schema envelope
            body = msg.value
            payload = body.get("payload", body) if isinstance(body, dict) else body

            # 1) Live cache to Redis
            try:
                update_redis(r, payload)
            except Exception as e:
                logger.warning(f"Redis write failed: {e}")

            # 2) Rule-based alert generation
            for alert in evaluate_rules(payload):
                wrapped = {"schema": ALERT_SCHEMA, "payload": alert}
                producer.send(ALERTS_TOPIC, key=alert.get("vehicle_id"), value=wrapped)
                alerts_produced += 1

            processed += 1
            if processed % 500 == 0:
                logger.info(f"Processed {processed:,} events | Alerts produced: {alerts_produced:,}")
        except Exception as e:
            logger.exception(f"Error processing message: {e}")


if __name__ == "__main__":
    main()
