from fastapi import FastAPI, Query, Depends, HTTPException, status, Request
from fastapi.security import APIKeyHeader
from fastapi.responses import JSONResponse
from typing import List, Optional
from pathlib import Path
import json, asyncio, os, logging

# === Local modules ===
from rag.rag_module import build_vector_store, query_rag
from processing.data_processing import process_raw_results
from scraper.kafka_producer import send_urls  # new producer import

# === App Initialization ===
app = FastAPI(title="Distributed RAG Scraper API")

# === File Paths ===
DATA_RAW = Path("data/raw_results.json")
DATA_CLEAN = Path("data/cleaned.json")

# === Logging Setup ===
logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

# === API Key Authentication ===
API_KEY = os.getenv("API_KEY", "mysecretapikey123")
API_KEY_NAME = "X-API-Key"
api_key_header = APIKeyHeader(name=API_KEY_NAME, auto_error=True)

def verify_api_key(api_key: str = Depends(api_key_header)):
    if api_key != API_KEY:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing API Key",
        )

# === Rate Limiting ===
from slowapi import Limiter
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded

limiter = Limiter(key_func=get_remote_address)
app.state.limiter = limiter

@app.exception_handler(RateLimitExceeded)
def rate_limit_handler(request, exc):
    return JSONResponse(
        status_code=429,
        content={"error": "Rate limit exceeded. Please try again later."},
    )

# === Root Endpoint ===
@app.get("/")
def root():
    return {
        "message": "🚀 Distributed RAG Scraper API running!",
        "endpoints": ["/scrape", "/process", "/index", "/query", "/raw", "/cleaned"],
    }

# === Scrape Endpoint (Kafka Producer) ===
@app.get("/scrape")
@limiter.limit("10/minute")
async def scrape(
    request: Request,
    urls: Optional[List[str]] = Query(None, description="List of URLs to scrape"),
    _: str = Depends(verify_api_key),
):
    targets = urls or [
        "https://quotes.toscrape.com/page/1/",
        "https://quotes.toscrape.com/page/2/",
        "https://httpbin.org/html",
    ]
    log.info(f"Producing {len(targets)} URLs to Kafka...")
    await asyncio.to_thread(send_urls, targets)
    return {"status": "✅ URLs sent to Kafka", "count": len(targets)}

# === Process Endpoint ===
@app.get("/process")
@limiter.limit("5/minute")
def process(request: Request, _: str = Depends(verify_api_key)):
    process_raw_results()
    log.info("Data cleaned successfully.")
    return {"output": str(DATA_CLEAN), "message": "✅ Cleaned data successfully"}

# === Index Endpoint ===
@app.get("/index")
@limiter.limit("5/minute")
def index(request: Request, _: str = Depends(verify_api_key)):
    build_vector_store()
    log.info("Vector store built successfully.")
    return {"status": "✅ Vector store built and saved"}

# === Query Endpoint ===
@app.get("/query")
@limiter.limit("10/minute")
def query(request: Request, q: str, _: str = Depends(verify_api_key)):
    log.info(f"Running RAG query: {q}")
    answer = query_rag(q)
    return {"query": q, "answer": answer}

# === Raw Data Endpoint ===
@app.get("/raw")
@limiter.limit("5/minute")
def raw(request: Request, _: str = Depends(verify_api_key)):
    if DATA_RAW.exists():
        return json.loads(DATA_RAW.read_text(encoding="utf-8"))
    return {"error": "❌ raw_results.json not found. Run /scrape first."}

# === Cleaned Data Endpoint ===
@app.get("/cleaned")
@limiter.limit("5/minute")
def cleaned(request: Request, _: str = Depends(verify_api_key)):
    if DATA_CLEAN.exists():
        return json.loads(DATA_CLEAN.read_text(encoding="utf-8"))
    return {"error": "❌ cleaned.json not found. Run /process first."}
