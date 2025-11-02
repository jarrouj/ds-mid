# scraper/kafka_worker.py
import os, json, time, signal, threading
from typing import List, Dict
import ray
from kafka import KafkaConsumer
from scraper.distributed_scraper import fetch_parse   # uses your Ray scraper
from storage.mongo_store import save_result

# === Environment configuration ===
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "scrape-urls")
GROUP_ID = os.getenv("KAFKA_GROUP", "scraper-workers")

BATCH_SIZE = int(os.getenv("BATCH_SIZE", "5"))
POLL_TIMEOUT_MS = int(os.getenv("POLL_TIMEOUT_MS", "2000"))

shutdown_event = threading.Event()

# === Graceful shutdown handler ===
def handle_shutdown(signum, frame):
    print("⚠️ Received shutdown signal, stopping consumer...")
    shutdown_event.set()

signal.signal(signal.SIGINT, handle_shutdown)
signal.signal(signal.SIGTERM, handle_shutdown)

# === Process a batch of URLs using Ray ===
def process_batch(urls: List[str]) -> None:
    if not ray.is_initialized():
        ray.init(ignore_reinit_error=True)

    refs = [fetch_parse.remote(u) for u in urls]
    results: List[Dict] = ray.get(refs)

    for r in results:
        doc = {
            "url": r.get("url"),
            "status": r.get("status"),
            "elapsed_ms": r.get("elapsed_ms"),
            "title": r.get("title"),
            "html": r.get("html"),
            "text_snippet": r.get("text_snippet"),
            "error": r.get("error"),
            "timestamp": int(time.time()),
        }
        save_result(doc)

    ok = sum(1 for r in results if r.get("status") and 200 <= r["status"] < 400)
    print(f"✅ Saved batch → {ok}/{len(results)} success")

# === Main consumer loop ===
def main():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP,
        group_id=GROUP_ID,
        enable_auto_commit=True,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=10000,
    )

    print(f"👂 Listening to Kafka topic '{TOPIC}' (group: {GROUP_ID})...")
    buffer: List[str] = []

    while not shutdown_event.is_set():
        msg_pack = consumer.poll(timeout_ms=POLL_TIMEOUT_MS)
        for tp, messages in msg_pack.items():
            for m in messages:
                url = m.value.get("url")
                if url:
                    buffer.append(url)
                    print(f"← received: {url}")
                    if len(buffer) >= BATCH_SIZE:
                        process_batch(buffer)
                        buffer.clear()

    # Flush remaining URLs on exit
    if buffer:
        process_batch(buffer)

    consumer.close()
    print("👋 Kafka worker stopped cleanly.")

if __name__ == "__main__":
    main()
