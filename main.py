from fastapi import FastAPI
from pydantic import BaseModel
from kafka import KafkaProducer
import redis
import json
import time
import uuid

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


app = FastAPI(
    title="Kafka + Redis Event Processing Project",
    description="Final project: event streaming with Kafka and caching/statistics with Redis",
    version="1.0.0"
)


class EventRequest(BaseModel):
    user_id: int
    event_type: str
    page: str
    description: str | None = None


def get_redis_client():
    return redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        db=REDIS_DB,
        decode_responses=True
    )


def get_kafka_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8")
    )


@app.get("/")
def root():
    return {
        "status": "running",
        "project": "Kafka + Redis event processing system",
        "kafka_topic": KAFKA_TOPIC,
        "redis": f"{REDIS_HOST}:{REDIS_PORT}"
    }


@app.post("/events/send")
def send_event(event: EventRequest):
    producer = get_kafka_producer()

    event_data = {
        "event_id": str(uuid.uuid4()),
        "user_id": event.user_id,
        "event_type": event.event_type,
        "page": event.page,
        "description": event.description,
        "created_at": time.strftime("%Y-%m-%d %H:%M:%S")
    }

    producer.send(KAFKA_TOPIC, value=event_data)
    producer.flush()
    producer.close()

    return {
        "status": "sent",
        "topic": KAFKA_TOPIC,
        "event": event_data
    }


@app.get("/events/latest")
def get_latest_events():
    r = get_redis_client()

    raw_events = r.lrange(REDIS_EVENTS_KEY, 0, 19)

    events = []
    for raw_event in raw_events:
        events.append(json.loads(raw_event))

    return {
        "count": len(events),
        "events": events
    }


@app.get("/stats")
def get_stats():
    r = get_redis_client()

    total_events = r.get(REDIS_STATS_TOTAL_KEY)
    event_types = r.hgetall(REDIS_STATS_TYPES_KEY)

    return {
        "total_events": int(total_events) if total_events else 0,
        "event_types": event_types
    }


@app.delete("/cache/clear")
def clear_cache():
    r = get_redis_client()

    r.delete(REDIS_EVENTS_KEY)
    r.delete(REDIS_STATS_TOTAL_KEY)
    r.delete(REDIS_STATS_TYPES_KEY)

    return {
        "status": "redis cache cleared"
    }
