# processing/data_processing_mongo.py
from bs4 import BeautifulSoup
from storage.mongo_store import _get_collection
import json, os
from pathlib import Path

def clean_html(html: str) -> str:
    """Remove scripts, styles, and compress whitespace."""
    soup = BeautifulSoup(html or "", "html.parser")
    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()
    text = " ".join(soup.get_text(separator=" ", strip=True).split())
    return text

def process_from_mongo(limit: int = 50):
    raw_coll = _get_collection()  # from storage/mongo_store
    out_path = Path("data/cleaned.json")
    cleaned_docs = []

    print(f"🧹 Cleaning up to {limit} documents from Mongo...")
    for doc in raw_coll.find().limit(limit):
        html = doc.get("html", "")
        url = doc.get("url", "")
        text = clean_html(html)
        cleaned_docs.append({
            "url": url,
            "text": text[:2000],  # truncate long text
        })

    # save cleaned sample locally
    out_path.parent.mkdir(exist_ok=True)
    out_path.write_text(json.dumps(cleaned_docs, indent=2, ensure_ascii=False), encoding="utf-8")

    # optionally store cleaned data in a new Mongo collection
    clean_coll = raw_coll.database["clean_pages"]
    if cleaned_docs:
        clean_coll.insert_many(cleaned_docs)

    print(f"✅ Cleaned {len(cleaned_docs)} pages → {out_path}")
    print("✅ Also inserted into MongoDB collection: clean_pages")

if __name__ == "__main__":
    process_from_mongo(limit=100)
