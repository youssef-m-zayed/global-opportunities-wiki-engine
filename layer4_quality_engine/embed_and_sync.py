"""Layer 4 (v10): Stateful Gemini 768-dim halfvec Batch Embeddings + Hybrid Search Verifier ($0)."""
import os
import time
from pathlib import Path
import requests
from layer4_quality_engine.sync_parquet_to_postgres import sync_to_postgres

LIVE_V6_PARQUET = Path(os.getenv("LIVE_PARQUET_PATH", "data/lakehouse/live_opportunities.parquet"))
V7_DIR = Path(os.getenv("V7_LAKEHOUSE_DIR", "data/lakehouse/v7"))
V8_DIR = Path(os.getenv("V8_LAKEHOUSE_DIR", "data/lakehouse/v8"))
EMBED_BATCH_LIMIT = int(os.getenv("EMBED_BATCH_LIMIT", "300"))


def embed_texts_batch_768(texts: list[str], api_key: str = "") -> list[list[float] | None]:
    key = (api_key or os.getenv("GEMINI_API_KEY", "")).strip()
    if not key or not texts:
        return [None] * len(texts)

    url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-embedding-001:batchEmbedContents?key={key}"
    results: list[list[float] | None] = []
    chunk_size = 100

    for i in range(0, len(texts), chunk_size):
        chunk = texts[i:i + chunk_size]
        payload = {
            "requests": [
                {
                    "model": "models/gemini-embedding-001",
                    "content": {"parts": [{"text": (t or "opportunity")[:2000]}]},
                    "outputDimensionality": 768,
                }
                for t in chunk
            ]
        }
        embedded_chunk: list[list[float] | None] = [None] * len(chunk)
        for attempt in range(3):
            try:
                r = requests.post(url, json=payload, timeout=30)
                if r.status_code == 200:
                    embs = r.json().get("embeddings") or []
                    for j, e in enumerate(embs[:len(chunk)]):
                        vals = e.get("values")
                        if isinstance(vals, list) and len(vals) == 768:
                            embedded_chunk[j] = vals
                    break
                if r.status_code in (429, 503):
                    time.sleep(2 ** (attempt + 1))
                    continue
                break
            except Exception:
                time.sleep(1.0)
        results.extend(embedded_chunk)
        time.sleep(0.25)
    return results


def _vec_literal(vec: list[float] | None) -> str | None:
    if not vec:
        return None
    return "[" + ",".join(f"{x:.6f}" for x in vec) + "]"


def sync_all_to_supabase(
    database_url: str = "",
    gemini_key: str = "",
    v6_parquet: Path = LIVE_V6_PARQUET,
    v7_dir: Path = V7_DIR,
    v8_dir: Path = V8_DIR,
    run_delta_sync: bool = True,
) -> dict:
    db_url = (database_url or os.getenv("DATABASE_URL", "")).strip()
    g_key = (gemini_key or os.getenv("GEMINI_API_KEY", "")).strip()

    if not db_url:
        print("[embed-sync-v10] DATABASE_URL not set; skipping Supabase upsert.")
        return {"skipped": True, "reason": "DATABASE_URL not set"}

    import psycopg

    sync_stats = {}
    if run_delta_sync:
        sync_stats = sync_to_postgres(database_url=db_url, v6_parquet=v6_parquet, v7_dir=v7_dir, v8_dir=v8_dir)

    counts = {
        **sync_stats,
        "new_halfvec_embeddings": 0,
        "opportunities_halfvec_count": 0,
        "entities_halfvec_count": 0,
        "hybrid_search_sample": [],
    }

    with psycopg.connect(db_url, autocommit=False) as pg:
        with pg.cursor() as cur:
            if g_key:
                # 1. Prioritize pending program_entities without halfvec(768)
                cur.execute(
                    """
                    SELECT entity_id, canonical_name, category_l1, recurrence_pattern
                    FROM public.program_entities
                    WHERE embedding_halfvec IS NULL
                    ORDER BY verified_tier ASC, entity_id ASC
                    LIMIT %s;
                    """,
                    (EMBED_BATCH_LIMIT,),
                )
                ent_q = cur.fetchall()
                if ent_q:
                    vecs = embed_texts_batch_768([f"{r[1]} | {r[2]} | {r[3]}" for r in ent_q], g_key)
                    upd = [(_vec_literal(v), r[0]) for r, v in zip(ent_q, vecs) if v]
                    if upd:
                        cur.executemany(
                            "UPDATE public.program_entities SET embedding_halfvec = %s::halfvec(768) WHERE entity_id = %s;",
                            upd,
                        )
                        counts["new_halfvec_embeddings"] += len(upd)
                        pg.commit()

                # 2. Prioritize Egypt-eligible & zero-barrier opportunities without halfvec(768)
                cur.execute(
                    """
                    SELECT dedup_key, opportunity_name, category_l1, country, funding
                    FROM public.opportunities
                    WHERE status <> 'expired' AND category_l1 <> 'funder_graph' AND embedding_halfvec IS NULL
                    ORDER BY (LOWER(egypt_eligible) = 'yes') DESC, zero_barrier_flag DESC, opportunity_score DESC
                    LIMIT %s;
                    """,
                    (EMBED_BATCH_LIMIT,),
                )
                opp_q = cur.fetchall()
                if opp_q:
                    vecs = embed_texts_batch_768([f"{r[1]} | {r[2]} | {r[3]} | {r[4]}" for r in opp_q], g_key)
                    upd = [(_vec_literal(v), r[0]) for r, v in zip(opp_q, vecs) if v]
                    if upd:
                        cur.executemany(
                            "UPDATE public.opportunities SET embedding_halfvec = %s::halfvec(768) WHERE dedup_key = %s;",
                            upd,
                        )
                        counts["new_halfvec_embeddings"] += len(upd)
                        pg.commit()

                cur.execute("SELECT public.refresh_v10_materialized_views();")
                pg.commit()

                # 3. Verify Enterprise Hybrid Search RPC end-to-end
                q_vecs = embed_texts_batch_768(["nursing medical scholarship egypt"], g_key)
                q_lit = _vec_literal(q_vecs[0]) if (q_vecs and q_vecs[0]) else None
                cur.execute(
                    """
                    SELECT dedup_key, opportunity_name, category_l1, country, egypt_eligible, fee_usd, opportunity_score, rrf_score
                    FROM public.hybrid_search_opportunities('nursing medical scholarship egypt', %s::halfvec(768), NULL, NULL, FALSE, NULL, FALSE, 5, 0);
                    """,
                    (q_lit,),
                )
                counts["hybrid_search_sample"] = [
                    {
                        "dedup_key": r[0],
                        "opportunity_name": r[1],
                        "category_l1": r[2],
                        "country": r[3],
                        "egypt_eligible": r[4],
                        "fee_usd": float(r[5]),
                        "score": r[6],
                        "rrf_score": round(float(r[7]), 5),
                    }
                    for r in cur.fetchall()
                ]

            cur.execute("SELECT COUNT(*) FROM public.opportunities WHERE embedding_halfvec IS NOT NULL;")
            counts["opportunities_halfvec_count"] = int(cur.fetchone()[0] or 0)
            cur.execute("SELECT COUNT(*) FROM public.program_entities WHERE embedding_halfvec IS NOT NULL;")
            counts["entities_halfvec_count"] = int(cur.fetchone()[0] or 0)

    print(f"[embed-sync-v10] Completed: {counts}")
    return counts


if __name__ == "__main__":
    sync_all_to_supabase()
