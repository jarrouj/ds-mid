from bs4 import BeautifulSoup
import json, os

def clean_html(html):
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()
    text = soup.get_text(separator=" ", strip=True)
    return text

def process_raw_results():
    raw_path = "data/raw_data.json"
    if not os.path.exists(raw_path):
        print("❌ raw_data.json not found. Run the scraper first.")
        return

    with open(raw_path) as f:
        raw = json.load(f)

    cleaned = []
    for r in raw:
        text = clean_html(r["html"])
        cleaned.append({"url": r["url"], "text": text[:1000]})  # limit text

    with open("data/cleaned.json", "w") as f:
        json.dump(cleaned, f, indent=2)

    print(f"✅ Cleaned {len(cleaned)} pages → data/cleaned.json")

if __name__ == "__main__":
    process_raw_results()
