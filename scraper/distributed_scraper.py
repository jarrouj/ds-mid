import json, time
from typing import List, Dict
import ray, requests
from bs4 import BeautifulSoup
from pathlib import Path

DEFAULT_URLS = [
    "https://quotes.toscrape.com/page/1/",
    "https://quotes.toscrape.com/page/2/",
    "https://example.com/",
    "https://httpbin.org/html",
]
OUTPUT_RAW = Path("data/raw_results.json")
TIMEOUT = 12

@ray.remote
def fetch_parse(url: str) -> Dict:
    t0 = time.time()
    try:
        r = requests.get(url, timeout=TIMEOUT, headers={"User-Agent": "midterm-ds/1.0"})
        elapsed_ms = int((time.time() - t0) * 1000)
        html = r.text
        soup = BeautifulSoup(html, "html.parser")
        # light structured extraction
        title = soup.title.get_text(strip=True) if soup.title else ""
        text_snippet = " ".join(soup.get_text(" ").split())[:800]
        return {
            "url": url,
            "status": r.status_code,
            "elapsed_ms": elapsed_ms,
            "title": title,
            "html": html,            # keep raw html for processing phase
            "text_snippet": text_snippet,
            "error": None,
        }
    except Exception as e:
        elapsed_ms = int((time.time() - t0) * 1000)
        return {
            "url": url,
            "status": None,
            "elapsed_ms": elapsed_ms,
            "title": "",
            "html": "",
            "text_snippet": "",
            "error": repr(e),
        }

def run_distributed_scrape(urls: List[str]) -> None:
    OUTPUT_RAW.parent.mkdir(parents=True, exist_ok=True)
    ray.init(ignore_reinit_error=True)  # local multi-core; works fine on Windows

    # fan-out
    refs = [fetch_parse.remote(u) for u in urls]
    results = ray.get(refs)

    # persist
    with OUTPUT_RAW.open("w", encoding="utf-8") as f:
        json.dump(results, f, ensure_ascii=False, indent=2)

    # quick summary
    ok = sum(1 for r in results if r["status"] and 200 <= r["status"] < 400)
    print(f"✅ Distributed scraping complete → {OUTPUT_RAW}")
    print(f"   {ok}/{len(results)} successes")

if __name__ == "__main__":
    run_distributed_scrape(DEFAULT_URLS)
