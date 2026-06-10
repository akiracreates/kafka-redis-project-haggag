from kafka import KafkaConsumer
import redis
import json

from config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    REDIS_HOST,
    REDIS_PORT,
    REDIS_DB,
    REDIS_EVENTS_KEY,
    REDIS_STATS_TOTAL_KEY,
    REDIS_STATS_TYPES_KEY,
)


consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="project-consumer-group-haggag",
    value_deserializer=lambda value: json.loads(value.decode("utf-8"))
)

redis_client = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    db=REDIS_DB,
    decode_responses=True
)

print(f"Consumer started. Listening to topic: {KAFKA_TOPIC}")

for message in consumer:
    event = message.value

    print(f"Received event: {event}")

    redis_client.lpush(REDIS_EVENTS_KEY, json.dumps(event, ensure_ascii=False))
    redis_client.ltrim(REDIS_EVENTS_KEY, 0, 19)

    redis_client.incr(REDIS_STATS_TOTAL_KEY)

    event_type = event.get("event_type", "unknown")
    redis_client.hincrby(REDIS_STATS_TYPES_KEY, event_type, 1)

    print("Event saved to Redis")
