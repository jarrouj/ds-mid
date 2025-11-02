import scrapy
from scrapy.crawler import CrawlerProcess
import json

class GenericSpider(scrapy.Spider):
    name = "generic"
    start_urls = [
        "https://example.com",
        "https://quotes.toscrape.com",
    ]

    def parse(self, response):
        yield {
            "url": response.url,
            "html": response.text,
        }

if __name__ == "__main__":
    process = CrawlerProcess(settings={
        "FEEDS": {"data/raw_data.json": {"format": "json"}},
        "LOG_LEVEL": "ERROR"
    })
    process.crawl(GenericSpider)
    process.start()
    print("✅ Scraping complete! Data saved to data/raw_data.json")
