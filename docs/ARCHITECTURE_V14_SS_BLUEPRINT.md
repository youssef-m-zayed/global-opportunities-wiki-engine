# SS Planetary Deep Search & Formal Knowledge Foundation (v14 Architecture)

**Status:** Production Architecture Blueprint & Implementation Specification  
**Target Budget:** `$0/month` Core Tier -> Elastic Enterprise Scale  
**Canonical Repo:** `youssef-m-zayed/global-opportunities-wiki-engine`

---

## 1. Architectural Vision ("Company A-to-Z Foundation")
Most scholarship/opportunity sites fail for three structural reasons:
1. **Stale Link Lists:** They scrape aggregator blogs with broken or affiliate links instead of monitoring canonical sources.
2. **Shallow Keyword Matching:** Search matches words in titles rather than semantic intent, eligibility constraints, and multi-hop institutional relationships.
3. **Zero Provenance or Formal Logic:** Users cannot verify *why* they are eligible, *which clause* in an official PDF states an IELTS waiver or age cap, or *how* requirements changed year-over-year.

**SS (Global Opportunities Wikipedia)** solves this with a **5-Tier Sovereign Knowledge & Deep-Search Fabric**:
- **Tier 1 — Omni-Source Ingestion & Unwrapper:** 20-shard Common Crawl + 5-shard 195-country ccTLD swarm + ROR/OpenAlex/Wikidata/NSF/Grants.gov/EU SEDIA/Telegram/RSS + Official-URL Unwrapper (`TIER_1_OFFICIAL` enforcement).
- **Tier 2 — Immutable Cold Lakehouse & Time-Travel Archive (Unlimited `$0`):** Zstd Apache Parquet on Hugging Face Datasets + GitHub Releases (`148,649+` live + historical cycles, `opportunity_revisions.parquet`, `golden_opportunities.parquet`, `country_corridors.parquet`, `master_graph_edges.parquet`).
- **Tier 3 — Storage-Guarded Hot Relational + Vector Graph (`Supabase PostgreSQL 17 + pgvector 0.8.2`, `< 380 MB`):** Compact ~30K Hot Tier storing 100% of verified seeds, Egypt-eligible & core-track listings, `organizations`, `program_entities`, `program_cycles`, `eligibility_rules`, `policy_evidence_chunks`, `master_graph_edges`, `community_outcomes`, and `verification_signals`.
- **Tier 4 — Edge AI Deep-Search & Neural Reranker (`Cloudflare Workers + Vectorize + Workers AI + KV`):** Sub-second Bilingual Query Decomposition, 384-dim Matryoshka Hybrid Recall, Cross-Encoder Reranking (`@cf/baai/bge-reranker-base`), and Live On-Demand Deep Research Dossiers.
- **Tier 5 — Canonical Entity Knowledge UI & Public Open API (`/api/v1/*`, `/api/v14/*`, `/wiki/{slug}`):** Schema.org JSON-LD entity pages, Formal Eligibility Verdict proofs, Temporal Revision timelines, and RSS/Parquet feeds for downstream web, mobile, Telegram, and B2B clients.

---

## 2. 4-Stage Deep Search Execution Pipeline

```
User Natural Query (Arabic / English / Multi-Constraint)
   │
   ▼
[Stage 1: Cloudflare Edge Query Decomposer + KV Cache (5m TTL)]
   ├─ Extracts structured constraints: intent track, ISO-2 country,
   │  max_fee_usd, no_ielts_only, age, degree level, expanded synonyms
   └─ Generates 384-dim Query Vector (Gemini Matryoshka OR Workers AI BGE)
   │
   ▼
[Stage 2: Multi-Modal Hybrid Recall (Supabase pgvector 0.8.2 + CF Vectorize)]
   ├─ Dense HNSW (`halfvec(384)` with `hnsw.iterative_scan = relaxed_order`)
   ├─ Binary Quantized Coarse HNSW (`bit(384)` Hamming `<~>` prefilter)
   ├─ Weighted Full-Text (`search_tsv` A/B/C GIN)
   ├─ Clause-Level Official PDF/Subpage RAG (`policy_evidence_chunks`)
   └─ 2-Hop Graph Neighborhood (`organizations` ↔ `program_entities` ↔ `master_graph_edges`)
   │
   ▼
[Stage 3: Deterministic Eligibility Proof & Cross-Encoder Neural Rerank]
   ├─ `evaluate_eligibility_proof()` checks age, ISO2 allow/deny, GPA,
   │  degree chain, English policy & outputs ELIGIBLE / CONDITIONAL / INELIGIBLE + verbatim quote
   ├─ Workers AI `@cf/baai/bge-reranker-base` rescores Top 20 `(query, enriched_passage)` pairs
   └─ TrustRank × Cycle Stability × Deadline Urgency × Scam-Shield fusion
   │
   ▼
[Stage 4: On-Demand Deep Research Dossier (`/api/v14/dossier`)]
   ├─ Joins Entity + Organization + Cycles + Eligibility Proof + Policy Chunks + Revisions + Community Outcomes
   ├─ Optionally fetches live official apply portal if fresh analysis requested
   └─ Outputs structured Wikipedia Dossier with verifiable citations & risk warnings
```

---

## 3. Vector Compression & Storage Math (`< 380 MB` Free-Tier Guarantee)

| Storage Object | Dimension / Format | Size Budget Strategy |
|---|---|---|
| `opportunities.embedding_384` | `halfvec(384)` (Matryoshka) | `768 bytes/row` -> ~`22 MB` + ~`24 MB` HNSW for 30,000 Hot rows |
| `opportunities.embedding_bin` | `bit(384)` (Binary Quantized) | `48 bytes/row` -> `< 3 MB` including Hamming HNSW index |
| `policy_evidence_chunks` | 750-char official clauses + `halfvec(384)` | Capped at top 15,000 clauses -> `~25 MB` |
| Legacy bloat removal | Prune excess non-Egypt grants/clinical rows beyond Hot Tier (`~30K` rows hot; `148K+` in HF Cold Archive) | Reclaims `~160 MB` back from `276 MB` |
| Cloudflare `VECTORIZE` (`ss-opp-vectors`) | `384-dim cosine` | Free tier covers `5M` stored dims (`~13,020` edge vectors) |

---

## 4. Uncopyable Wikipedia Moat Layers
1. **Canonical Entity Graph & Revision Provenance:** Immutable diffs (`opportunity_revisions`) + `opportunity_change_log` trigger preserve historical deadlines, stipend changes, and cycle stability across years.
2. **Clause-Level Official Evidence (`policy_evidence_chunks`):** Every structured rule cites a verbatim quote and official source URL from HTML + 1-hop PDF handbooks.
3. **Empirical Community & Verification Signals (`community_outcomes` + `verification_signals`):** Aggregated applicant GPA/IELTS acceptance bands and weighted link-rot/scam-shield votes create a compounding dataset moat that pure web scrapers cannot duplicate.
4. **Clean Upgrade Path (A-to-Z Startup Ready):**
   - `$0/mo` Phase: Current GitHub Actions + Supabase Free + Cloudflare Workers Free + Hugging Face Datasets.
   - `$25–$50/mo` Scale Phase: Remove the `380 MB` Hot Tier cap to push `1M+` rows + `5M+` PDF clauses into Supabase Pro + Cloudflare R2/Vectorize Paid with zero schema rewrite (`ss_deep_search_v14` & `/api/v14/*` contracts remain identical).
