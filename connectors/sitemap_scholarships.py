"""Wrapper connector delegating to stateful Layer 2B Sitemap Scholarship & Fellowship Harvester."""
from connectors.common import write_ndjson
from layer2_planetary_crawler.sitemap_harvester import harvest_sitemaps

if __name__ == "__main__":
    write_ndjson("layer2_sitemap_discoveries.ndjson", harvest_sitemaps())
