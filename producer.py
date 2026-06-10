from kafka import KafkaProducer
import json
import time
import uuid

from config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC


producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8")
)


events = [
    {
        "event_id": str(uuid.uuid4()),
        "user_id": 101,
        "event_type": "page_view",
        "page": "/home",
        "description": "User opened home page",
        "created_at": time.strftime("%Y-%m-%d %H:%M:%S")
    },
    {
        "event_id": str(uuid.uuid4()),
        "user_id": 102,
        "event_type": "button_click",
        "page": "/products",
        "description": "User clicked buy button",
        "created_at": time.strftime("%Y-%m-%d %H:%M:%S")
    },
    {
        "event_id": str(uuid.uuid4()),
        "user_id": 103,
        "event_type": "login",
        "page": "/login",
        "description": "User logged into account",
        "created_at": time.strftime("%Y-%m-%d %H:%M:%S")
    },
    {
        "event_id": str(uuid.uuid4()),
        "user_id": 101,
        "event_type": "page_view",
        "page": "/profile",
        "description": "User opened profile page",
        "created_at": time.strftime("%Y-%m-%d %H:%M:%S")
    },
    {
        "event_id": str(uuid.uuid4()),
        "user_id": 104,
        "event_type": "logout",
        "page": "/logout",
        "description": "User logged out",
        "created_at": time.strftime("%Y-%m-%d %H:%M:%S")
    }
]


for event in events:
    producer.send(KAFKA_TOPIC, value=event)
    print(f"Sent event: {event}")

producer.flush()
producer.close()

print("All events were sent to Kafka")
