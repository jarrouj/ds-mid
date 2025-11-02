# storage/mongo_store.py
from pymongo import MongoClient

# Connect once and reuse the client
_client = MongoClient("mongodb://localhost:27017")

# Use your database name (e.g., scraper_db)
_db = _client["scraper_db"]

# Default collection where raw results are stored
_collection = _db["results"]

def save_result(doc: dict):
    """Save a scraped document to MongoDB."""
    _collection.insert_one(doc)

def _get_collection():
    """Return the MongoDB collection handle for raw results."""
    return _collection
