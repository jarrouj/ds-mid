# scraper/kafka_producer.py
import json, os
from kafka import KafkaProducer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "scrape-urls")

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

def send_urls(urls):
    for url in urls:
        msg = {"url": url}
        producer.send(TOPIC, msg)
        print(f"📤 Sent → {url}")
    producer.flush()
    print("✅ All URLs sent to Kafka.")
