# queue/producer.py
import json
import sys
from kafka import KafkaProducer

TOPIC = "scrape-urls"
BOOTSTRAP = "localhost:9092"

def get_urls_from_args_or_default() -> list[str]:
    if len(sys.argv) > 1:
        return sys.argv[1:]
    # default URLs
    return [
        "https://quotes.toscrape.com/page/1/",
        "https://quotes.toscrape.com/page/2/",
        "https://example.com/",
        "https://httpbin.org/html",
    ]

def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=5,
    )
    urls = get_urls_from_args_or_default()
    for u in urls:
        msg = {"url": u}
        producer.send(TOPIC, value=msg)
        print(f"→ queued: {u}")
    producer.flush()
    print(f"✅ Enqueued {len(urls)} URL(s) to topic '{TOPIC}'")

if __name__ == "__main__":
    main()
