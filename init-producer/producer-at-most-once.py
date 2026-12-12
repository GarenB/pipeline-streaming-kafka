from confluent_kafka import Producer, KafkaException
from confluent_kafka.admin import AdminClient
import os, random, time

BROKER = os.getenv("BROKER", "kafka-1:9092")
TOPIC = os.getenv("TOPIC", "weather")
CITIES = [
    "Paris", "Marseille", "Lyon", "Toulouse", "Nice",
    "Nantes", "Montpellier", "Strasbourg", "Bordeaux", "Lille"
]
N_MESSAGES = 10_000

def wait_for_topic(broker, topic, timeout=60):
    admin = AdminClient({'bootstrap.servers': broker})
    for i in range(timeout):
        try:
            md = admin.list_topics(timeout=3)
            if topic in md.topics:
                print(f"Topic '{topic}' is ready!")
                return True
            print(f"Waiting for topic '{topic}' to be created... ({i+1}/{timeout})")
        except KafkaException as e:
            print(f"Kafka not reachable yet: {e}")
        time.sleep(2)
    raise TimeoutError(f"Topic '{topic}' not found after {timeout*2} seconds.")

def on_delivery(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message delivered to partition {msg.partition()}")

def main():
    wait_for_topic(BROKER, TOPIC)
    conf = {
        'bootstrap.servers': BROKER,
	    'acks': 0,
	    'retries': 0,
        "linger.ms": 0,
        "enable.idempotence": False,
    }
    p = Producer(conf)

    for i in range(N_MESSAGES):
        city = random.choice(CITIES)
        temperature = round(random.uniform(-5, 40), 1)
        msg = f'{{"city":"{city}","temperature":{temperature},"ts":{int(time.time())}}}'
        try:
            p.produce(TOPIC, key=city, value=msg, on_delivery=on_delivery)
        except BufferError:
            print("Buffer full")

    p.flush(2.0)
    print("Finished producing 10K messages.")

if __name__ == "__main__":
    main()
