# Global Opportunities Wikipedia — Planetary Lakehouse + Live DuckDB-WASM Web App (v4 — $0/month)

All-in-one A-to-Z planetary opportunities engine + zero-backend interactive world-map web app:
- **Layer 1:** 9 Live APIs + 3 Official Bulk Dumps (`Grants.gov Daily XML` up to 50K, `OpenAlex Funders & Institutions`, `NSF Awards`)
- **Layer 2:** 5 Parallel **Common Crawl CDX + WARC Byte-Range** Shards + **Schema.org JSON-LD Extractor**
- **Layer 3:** **DuckDB** Hive-Partitioned Zstd Parquet + **Hugging Face Datasets** ($0 unlimited storage) + **GitHub Releases** ($0 CDN)
- **Layer 4:** Zero-LLM Classifier + **SimHash64** Near-Dedup + Async Liveness Checker
- **Live Web App (`docs/index.html`):** Interactive **World Map** + **DuckDB-WASM** in-browser Parquet SQL search + Egypt/$0-fee/No-IELTS instant filters — auto-deployed to **GitHub Pages** every 6 hours at **$0/month**!

## 1-Command Deploy on Windows (PowerShell)
```powershell
powershell -ExecutionPolicy Bypass -File .\upgrade_to_v4.ps1
```
*(Optional: add `-HfToken "hf_xxx" -HfDatasetRepo "your-user/global-opportunities-lakehouse"` to enable unlimited Hugging Face Parquet hosting automatically!)*
