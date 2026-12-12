import os
import time
import random
from confluent_kafka import Consumer, KafkaException

BROKER = os.getenv("BROKER", "kafka-1:9092")
TOPIC = os.getenv("TOPIC", "weather")
GROUP_ID = os.getenv("GROUP_ID", "weather-group")
CLIENT_ID = os.getenv("CLIENT_ID", f"consumer-{random.randint(1000,9999)}")
SLEEP_INTERVAL = float(os.getenv("SLEEP_INTERVAL", 1))

conf = {
    'bootstrap.servers': BROKER,
    'group.id': GROUP_ID,
    'client.id': CLIENT_ID,
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False
}

c = Consumer(conf)
c.subscribe([TOPIC])

print(f"[{CLIENT_ID}] Starting consumption on topic '{TOPIC}'...")

try:
    while True:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"[{CLIENT_ID}] Error: {msg.error()}")
            continue

        print(f"[{CLIENT_ID}] {msg.key().decode('utf-8')}: {msg.value().decode('utf-8')}")

        c.commit(asynchronous=False)

        time.sleep(SLEEP_INTERVAL)

except KeyboardInterrupt:
    print(f"[{CLIENT_ID}] Interrupted. Shutting down...")

finally:
    c.close()
