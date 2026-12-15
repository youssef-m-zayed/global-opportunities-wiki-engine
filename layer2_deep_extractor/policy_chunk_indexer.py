"""Layer 2 (v14): Clause-Level Official Policy & PDF RAG Indexer ($0)."""
import hashlib
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
import duckdb

DEEP_CRAWL_NDJSON = Path(os.getenv("DEEP_CRAWL_OUT_NDJSON", "data/out/deep_crawled_texts.ndjson"))
RULES_NDJSON = Path(os.getenv("V7_RULES_NDJSON", "data/out/v7_eligibility_rules.ndjson"))
DRIVE_SEEDS_JSON = Path(os.getenv("DRIVE_SEEDS_JSON", "data/drive_deep_sync_seeds.json"))
V14_DIR = Path(os.getenv("V14_LAKEHOUSE_DIR", "data/lakehouse/v14"))
MAX_CHUNKS_TOTAL = int(os.getenv("MAX_POLICY_CHUNKS", "12000"))

HIGH_SIGNAL_RE = re.compile(
    r"\b(eligib|nationality|citizen|egypt|age|years old|gpa|grade|ielts|toefl|moi|"
    r"medium of instruction|english|stipend|tuition|housing|flight|visa|insurance|"
    r"deadline|transcript|recommendation|statement of purpose|funding|fully funded)\b",
    re.I,
)


def classify_section_label(text: str) -> str:
    low = (text or "").lower()
    if any(k in low for k in ("ielts", "toefl", "english", "medium of instruction", "language")):
        return "english_policy"
    if any(k in low for k in ("stipend", "tuition", "flight", "housing", "visa", "funding", "award")):
        return "financial_coverage"
    if any(k in low for k in ("transcript", "recommendation", "motivation", "passport", "document", "cv")):
        return "required_documents"
    if any(k in low for k in ("deadline", "open", "close", "cycle", "november", "december", "january", "february")):
        return "timeline_deadline"
    if any(k in low for k in ("eligib", "age", "gpa", "nationality", "citizen", "bachelor", "master", "phd")):
        return "eligibility_criteria"
    return "general"


def segment_high_signal_clauses(
    text: str,
    chunk_size: int = 750,
    overlap: int = 120,
    max_chunks_per_doc: int = 8,
) -> list[dict]:
    clean = re.sub(r"\s+", " ", text or "").strip()
    if len(clean) < 80:
        return []
    step = max(200, chunk_size - overlap)
    raw_windows: list[tuple[int, str]] = []
    for pos in range(0, len(clean), step):
        win = clean[pos:pos + chunk_size].strip()
        if len(win) < 80:
            continue
        hits = len(HIGH_SIGNAL_RE.findall(win))
        raw_windows.append((hits, win))
        if pos + chunk_size >= len(clean):
            break

    # Prioritize policy-dense windows while keeping early overview window
    scored = []
    for idx, (hits, win) in enumerate(raw_windows):
        bonus = 2 if idx == 0 else 0
        scored.append((hits + bonus, idx, win))
    scored.sort(key=lambda x: (-x[0], x[1]))
    chosen = sorted(scored[:max_chunks_per_doc], key=lambda x: x[1])
    return [
        {
            "chunk_index": i,
            "section_label": classify_section_label(win),
            "chunk_text": win,
        }
        for i, (_, _, win) in enumerate(chosen)
    ]


def collect_policy_chunks(
    deep_crawl_path: Path = DEEP_CRAWL_NDJSON,
    rules_path: Path = RULES_NDJSON,
    drive_path: Path = DRIVE_SEEDS_JSON,
) -> list[dict]:
    chunks: list[dict] = []
    seen_ids: set[str] = set()

    def _add(entity_id: str, dedup_key: str, slug: str, source_url: str, doc_type: str, idx: int, label: str, text: str, sha: str = "") -> None:
        clean_txt = re.sub(r"\s+", " ", text or "").strip()[:1200]
        if len(clean_txt) < 30:
            return
        cid = hashlib.sha256(f"{slug}|{source_url}|{idx}|{clean_txt[:160]}".encode("utf-8")).hexdigest()[:24]
        if cid in seen_ids:
            return
        seen_ids.add(cid)
        chunks.append({
            "chunk_id": cid,
            "entity_id": entity_id,
            "dedup_key": dedup_key,
            "slug": slug,
            "source_url": source_url,
            "doc_type": doc_type,
            "chunk_index": idx,
            "section_label": label,
            "chunk_text": clean_txt,
            "content_sha256": (sha or hashlib.sha256(clean_txt.encode("utf-8")).hexdigest())[:64],
        })

    if deep_crawl_path.exists() and deep_crawl_path.stat().st_size > 0:
        for line in deep_crawl_path.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not line.strip():
                continue
            try:
                rec = json.loads(line)
            except Exception:
                continue
            slug = str(rec.get("slug") or "")
            url = str(rec.get("target_url") or "")
            sha = str(rec.get("content_sha256") or "")
            subs = rec.get("sublinks_crawled") or []
            dtype = "pdf" if any(str(s).lower().endswith(".pdf") for s in subs) or url.lower().endswith(".pdf") else ("sublink" if subs else "html")
            for seg in segment_high_signal_clauses(rec.get("combined_text") or ""):
                _add(f"ent_{slug}" if slug else "", "", slug, url, dtype, seg["chunk_index"], seg["section_label"], seg["chunk_text"], sha)

    if rules_path.exists() and rules_path.stat().st_size > 0:
        for line in rules_path.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not line.strip():
                continue
            try:
                rec = json.loads(line)
            except Exception:
                continue
            slug = str(rec.get("slug") or "")
            url = str(rec.get("source_url") or "")
            quotes = rec.get("evidence_quotes") or []
            for idx, q in enumerate(quotes[:6]):
                if isinstance(q, dict):
                    field = str(q.get("field") or "eligibility_criteria")
                    quote = str(q.get("quote") or "")
                    _add(f"ent_{slug}" if slug else "", "", slug, url, "extracted_quote", idx, field, quote)

    if drive_path.exists():
        try:
            for item in json.loads(drive_path.read_text(encoding="utf-8")):
                eid = str(item.get("id") or "")
                url = str(item.get("official_url") or "")
                dkey = hashlib.sha256(url.lower().encode("utf-8")).hexdigest()[:16] if url else ""
                summary = (
                    f"{item.get('title', '')} | Region/Country: {item.get('country_iso2', 'GL')} | "
                    f"Track: {item.get('track', '')} | Funding: {item.get('funding', '')} | "
                    f"Typical Window: {item.get('typical_window', '')} | Egypt Eligible: Yes (Verified Tier-1 Official Seed)"
                )
                _add(eid, dkey, eid.lower(), url, "curated_tier1", 0, "financial_coverage", summary)
        except Exception:
            pass

    return chunks[:MAX_CHUNKS_TOTAL]


def build_and_sync_policy_chunks(database_url: str = "") -> dict:
    V14_DIR.mkdir(parents=True, exist_ok=True)
    pq_path = V14_DIR / "policy_evidence_chunks.parquet"
    chunks = collect_policy_chunks()

    con = duckdb.connect()
    if chunks:
        ndjson_tmp = V14_DIR / "_chunks_tmp.ndjson"
        with ndjson_tmp.open("w", encoding="utf-8") as fh:
            for c in chunks:
                fh.write(json.dumps(c, ensure_ascii=False) + "\n")
        con.execute(
            f"COPY (SELECT * FROM read_json_auto('{ndjson_tmp.as_posix()}', ignore_errors=true)) TO '{pq_path.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
        ndjson_tmp.unlink(missing_ok=True)
    else:
        con.execute(
            f"""
            COPY (
                SELECT '' AS chunk_id, '' AS entity_id, '' AS dedup_key, '' AS slug, '' AS source_url,
                       'html' AS doc_type, 0 AS chunk_index, 'general' AS section_label,
                       '' AS chunk_text, '' AS content_sha256
                WHERE 1=0
            ) TO '{pq_path.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )

    db_url = (database_url or os.getenv("DATABASE_URL", "")).strip()
    synced = 0
    if db_url and chunks:
        import psycopg
        from layer4_quality_engine.sync_parquet_to_postgres import MAX_DB_MB, get_db_size_mb

        with psycopg.connect(db_url, autocommit=False) as pg:
            with pg.cursor() as cur:
                if get_db_size_mb(cur) < MAX_DB_MB:
                    cur.executemany(
                        """
                        INSERT INTO public.policy_evidence_chunks (
                            chunk_id, entity_id, dedup_key, slug, source_url, doc_type,
                            chunk_index, section_label, chunk_text, content_sha256, updated_at
                        )
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,NOW())
                        ON CONFLICT (chunk_id) DO UPDATE SET
                            chunk_text = EXCLUDED.chunk_text,
                            section_label = EXCLUDED.section_label,
                            updated_at = NOW();
                        """,
                        [
                            (
                                c["chunk_id"], c["entity_id"] or None, c["dedup_key"] or None,
                                c["slug"] or None, c["source_url"], c["doc_type"],
                                int(c["chunk_index"]), c["section_label"], c["chunk_text"],
                                c["content_sha256"],
                            )
                            for c in chunks
                        ],
                    )
                    # Resolve missing entity_id / dedup_key links via slug/official_url inside Postgres
                    cur.execute(
                        """
                        UPDATE public.policy_evidence_chunks pec
                        SET entity_id = pe.entity_id
                        FROM public.program_entities pe
                        WHERE pec.entity_id IS NULL AND pec.slug = pe.slug;
                        """
                    )
                    cur.execute(
                        """
                        UPDATE public.policy_evidence_chunks pec
                        SET dedup_key = o.dedup_key
                        FROM public.opportunities o
                        WHERE pec.dedup_key IS NULL AND (pec.entity_id = o.id OR pec.source_url = o.official_url);
                        """
                    )
                    synced = len(chunks)
                    pg.commit()

    print(f"[policy-chunks-v14] indexed={len(chunks)}, pg_synced={synced} -> {pq_path}")
    return {"chunks_indexed": len(chunks), "pg_synced": synced, "parquet": str(pq_path)}


if __name__ == "__main__":
    build_and_sync_policy_chunks()
