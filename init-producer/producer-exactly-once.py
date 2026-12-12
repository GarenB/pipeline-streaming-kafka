from confluent_kafka import Producer, KafkaException
from confluent_kafka.admin import AdminClient
import os, random, time
import uuid

BROKER = os.getenv("BROKER", "kafka-1:9092")
TOPIC = os.getenv("TOPIC", "weather")
TXN_ID = os.getenv("TXN_ID", "weather-producer-exactly-once-1")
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

def main():
    wait_for_topic(BROKER, TOPIC)
    conf = {
        'bootstrap.servers': BROKER,
	    'acks': 'all',
	    'enable.idempotence': True,
        'retries': 1000000,
        'linger.ms': 5, 
	    'transactional.id': TXN_ID,
    }
    p = Producer(conf)
    p.init_transactions()

    try:
        p.begin_transaction()
        for i in range(N_MESSAGES):
            city = random.choice(CITIES)
            temperature = round(random.uniform(-5, 40), 1)
            msg = f'{{"city":"{city}","temperature":{temperature},"ts":{int(time.time())}}}'
            p.produce(TOPIC, key=city, value=msg)
            p.poll(0)

        p.commit_transaction()
        print("Finished producing 10K messages.")

    except KafkaException as e:
        print(f"Error: {e}, aborting transaction")
        p.abort_transaction()

    finally:
        p.flush(5)

if __name__ == "__main__":
    main()
