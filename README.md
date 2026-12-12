# Planetary 4-Layer Global Opportunities Lakehouse Engine (v3 — $0/month)

Full A-to-Z distributed ingestion & open-data lakehouse built to scale **Youssef's Global Opportunities Wikipedia** to **100K–10M+ live opportunities** and **100M+ funder/institution/grant records** at **$0/month**:

- **Layer 1 (`layer1_bulk_dumps/` + `connectors/`):** 9 Live APIs + Official Bulk Dumps (`Grants.gov Daily XML Extract`, `OpenAlex Global Funders & Institutions`, `NSF Awards`) running with high-scale caps (5K–50K rows/job).
- **Layer 2 (`layer2_planetary_crawler/`):** Sharded **Common Crawl CDX + WARC Byte-Range Harvester** + **Schema.org JSON-LD Extractor** (`MonetaryGrant`, `Scholarship`, `JobPosting`, `Course`, `Event`) harvesting global `.edu`/`.ac.*`/`.gov`/`.org` pages without downloading terabytes.
- **Layer 3 (`layer3_lakehouse/`):** **DuckDB** Hive-Partitioned Zstd Parquet builder (`track=.../iso2=.../*.parquet`) + `map_counts.json` + automatic publisher to **GitHub Releases** and **Hugging Face Datasets** (unlimited free Parquet hosting).
- **Layer 4 (`layer4_quality_engine/`):** Zero-LLM 10,000 rec/s track/funding/trust classifier + **64-bit SimHash** near-duplicate collapsing + `aiohttp` async liveness checker.

## 1-Command Upgrade on Windows (PowerShell)
```powershell
powershell -ExecutionPolicy Bypass -File .\upgrade_to_v3.ps1
```
