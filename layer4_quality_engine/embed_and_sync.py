"""Layer 4 (v14): Matryoshka 384-dim + 768-dim Batch Embeddings, Cloudflare Vectorize Dual-Sync & Hybrid Search Verifier ($0)."""
import os
import time
from pathlib import Path
import requests
from layer4_quality_engine.sync_parquet_to_postgres import MAX_DB_MB, get_db_size_mb, sync_to_postgres

LIVE_V6_PARQUET = Path(os.getenv("LIVE_PARQUET_PATH", "data/lakehouse/live_opportunities.parquet"))
V7_DIR = Path(os.getenv("V7_LAKEHOUSE_DIR", "data/lakehouse/v7"))
V8_DIR = Path(os.getenv("V8_LAKEHOUSE_DIR", "data/lakehouse/v8"))
EMBED_BATCH_LIMIT = int(os.getenv("EMBED_BATCH_LIMIT", "240"))
ENTITIES_BATCH_LIMIT = int(os.getenv("ENTITIES_BATCH_LIMIT", "320"))
CHUNKS_BATCH_LIMIT = int(os.getenv("CHUNKS_BATCH_LIMIT", "160"))
VECTORIZE_SYNC_LIMIT = int(os.getenv("VECTORIZE_SYNC_LIMIT", "1000"))


def embed_texts_batch(texts: list[str], api_key: str = "", dim: int = 384) -> list[list[float] | None]:
    key = (api_key or os.getenv("GEMINI_API_KEY", "")).strip()
    if not key or not texts:
        return [None] * len(texts)

    url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-embedding-001:batchEmbedContents?key={key}"
    results: list[list[float] | None] = []
    chunk_size = 40

    for i in range(0, len(texts), chunk_size):
        chunk = texts[i:i + chunk_size]
        payload = {
            "requests": [
                {
                    "model": "models/gemini-embedding-001",
                    "content": {"parts": [{"text": (t or "opportunity")[:1200]}]},
                    "outputDimensionality": dim,
                }
                for t in chunk
            ]
        }
        embedded_chunk: list[list[float] | None] = [None] * len(chunk)
        daily_exhausted = False
        for attempt in range(3):
            try:
                r = requests.post(url, json=payload, timeout=30)
                if r.status_code == 200:
                    embs = r.json().get("embeddings") or []
                    for j, e in enumerate(embs[:len(chunk)]):
                        vals = e.get("values")
                        if isinstance(vals, list) and len(vals) == dim:
                            embedded_chunk[j] = vals
                    break
                if r.status_code in (429, 503):
                    msg = r.text[:450]
                    low_msg = msg.lower()
                    if "per day" in low_msg or "perday" in low_msg or "requests per day" in low_msg:
                        print("[embed-v14] Gemini free-tier daily embedding quota reached; saving progress cleanly.", flush=True)
                        daily_exhausted = True
                        break
                    wait_s = 62 if ("per minute" in low_msg or "quota" in low_msg or "rate" in low_msg) else 20 * (attempt + 1)
                    print(f"[embed-v14] Gemini {r.status_code} rate limit; pacing {wait_s}s", flush=True)
                    time.sleep(wait_s)
                    continue
                print(f"[embed-v14] Gemini HTTP {r.status_code}: {r.text[:160]}", flush=True)
                break
            except Exception:
                time.sleep(1.0)
        results.extend(embedded_chunk)
        if daily_exhausted or all(v is None for v in embedded_chunk):
            results.extend([None] * max(0, len(texts) - len(results)))
            break
        # Gemini free tier allows 100 EmbedContent requests/minute (stay safely <=80/64s)
        if (i + chunk_size) < len(texts) and ((i // chunk_size) + 1) % 2 == 0:
            time.sleep(64)
        else:
            time.sleep(1.5)
    return results


def embed_texts_batch_768(texts: list[str], api_key: str = "") -> list[list[float] | None]:
    return embed_texts_batch(texts, api_key=api_key, dim=768)


def _vec_literal(vec: list[float] | None) -> str | None:
    if not vec:
        return None
    return "[" + ",".join(f"{x:.6f}" for x in vec) + "]"


def _parse_pg_halfvec(val) -> list[float] | None:
    if val is None:
        return None
    if isinstance(val, list):
        return [float(x) for x in val]
    s = str(val).strip().lstrip("[").rstrip("]")
    if not s:
        return None
    try:
        return [float(x) for x in s.split(",")]
    except Exception:
        return None


def push_vectors_to_cloudflare_edge(items: list[dict], edge_url: str = "", ingest_secret: str = "") -> int:
    url = (edge_url or os.getenv("EDGE_API_URL", "")).strip().rstrip("/")
    secret = (ingest_secret or os.getenv("INGEST_SECRET", "")).strip()
    if not url or not secret or not items:
        return 0
    pushed = 0
    for idx in range(0, len(items), 100):
        batch = items[idx:idx + 100]
        try:
            r = requests.post(
                f"{url}/api/v14/vectorize-ingest",
                json={"vectors": batch},
                headers={"Authorization": f"Bearer {secret}", "Content-Type": "application/json"},
                timeout=25,
            )
            if r.status_code == 200:
                pushed += int((r.json() or {}).get("upserted") or len(batch))
            else:
                print(f"[vectorize-sync-v14] Edge ingest HTTP {r.status_code}: {r.text[:160]}")
                break
        except Exception as e:
            print(f"[vectorize-sync-v14] Edge ingest skipped ({e})")
            break
    return pushed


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
        print("[embed-sync-v14] DATABASE_URL not set; skipping Supabase upsert.")
        return {"skipped": True, "reason": "DATABASE_URL not set"}

    import psycopg

    sync_stats = {}
    if run_delta_sync and os.getenv("SKIP_DELTA_SYNC", "0") != "1":
        sync_stats = sync_to_postgres(database_url=db_url, v6_parquet=v6_parquet, v7_dir=v7_dir, v8_dir=v8_dir)

    counts = {
        **sync_stats,
        "new_halfvec_384_embeddings": 0,
        "new_policy_chunk_embeddings": 0,
        "cloudflare_vectorize_pushed": 0,
        "opportunities_384_count": 0,
        "entities_384_count": 0,
        "policy_chunks_384_count": 0,
        "halted_by_storage_guard": sync_stats.get("halted_by_storage_guard", False),
        "hybrid_search_sample": [],
    }

    vectorize_buffer: list[dict] = []

    with psycopg.connect(db_url, autocommit=False) as pg:
        with pg.cursor() as cur:
            if g_key and get_db_size_mb(cur) < MAX_DB_MB:
                quota_hit = False
                # 1. Embed prioritized live opportunities FIRST (scholarships, fellowships, courses, Egypt-eligible)
                cur.execute(
                    """
                    SELECT dedup_key, opportunity_name, category_l1, country, funding, iso2, egypt_eligible, zero_barrier_flag, trust_rank
                    FROM public.opportunities
                    WHERE status <> 'expired'
                      AND category_l1 <> 'funder_graph'
                      AND embedding_384 IS NULL
                    ORDER BY
                        CASE
                            WHEN source_provider IN ('drive_deep_sync', 'elite_wikidata_seed', 'google_sheet_master') THEN 0
                            WHEN category_l1 IN ('scholarships', 'fellowships_exchanges', 'courses_training', 'hackathons_competitions', 'volunteering_humanitarian')
                                 AND NOT COALESCE(restricted_domestic, FALSE) THEN 1
                            WHEN LOWER(egypt_eligible) = 'yes' AND NOT COALESCE(restricted_domestic, FALSE) THEN 2
                            ELSE 3
                        END ASC,
                        (LOWER(egypt_eligible) = 'yes') DESC,
                        zero_barrier_flag DESC,
                        COALESCE(restricted_domestic, FALSE) ASC,
                        opportunity_score DESC
                    LIMIT %s;
                    """,
                    (EMBED_BATCH_LIMIT,),
                )
                opp_q = cur.fetchall()
                for idx in range(0, len(opp_q), 80):
                    if get_db_size_mb(cur) >= MAX_DB_MB:
                        counts["halted_by_storage_guard"] = True
                        break
                    chunk_rows = opp_q[idx:idx + 80]
                    vecs = embed_texts_batch([f"{r[1]} | {r[2]} | {r[3]} | {r[4]}" for r in chunk_rows], g_key, dim=384)
                    upd = []
                    for r, v in zip(chunk_rows, vecs):
                        if not v:
                            continue
                        upd.append((_vec_literal(v), r[0]))
                        vectorize_buffer.append({
                            "id": r[0],
                            "values": v,
                            "metadata": {
                                "name": str(r[1] or "")[:120],
                                "cat": str(r[2] or ""),
                                "iso2": str(r[5] or "XX"),
                                "egypt": str(r[6] or "Verify").lower() == "yes",
                                "zb": bool(r[7]),
                                "tr": int(r[8] or 75),
                            },
                        })
                    if upd:
                        cur.executemany(
                            "UPDATE public.opportunities SET embedding_384 = %s::halfvec(384) WHERE dedup_key = %s;",
                            upd,
                        )
                        counts["new_halfvec_384_embeddings"] += len(upd)
                        pg.commit()
                    print(f"[embed-v14] Opps 384-dim chunk {idx + len(chunk_rows)}/{len(opp_q)} embedded={len(upd)}", flush=True)
                    if not upd:
                        quota_hit = True
                        break

                # 2. Drain pending program_entities without Matryoshka halfvec(384)
                if not counts["halted_by_storage_guard"] and not quota_hit:
                    cur.execute(
                        """
                        SELECT entity_id, canonical_name, category_l1, recurrence_pattern
                        FROM public.program_entities
                        WHERE embedding_384 IS NULL
                        ORDER BY verified_tier ASC, entity_id ASC
                        LIMIT %s;
                        """,
                        (ENTITIES_BATCH_LIMIT,),
                    )
                    ent_q = cur.fetchall()
                    for idx in range(0, len(ent_q), 80):
                        if get_db_size_mb(cur) >= MAX_DB_MB:
                            counts["halted_by_storage_guard"] = True
                            break
                        chunk_rows = ent_q[idx:idx + 80]
                        vecs = embed_texts_batch([f"{r[1]} | {r[2]} | {r[3]}" for r in chunk_rows], g_key, dim=384)
                        upd = [(_vec_literal(v), r[0]) for r, v in zip(chunk_rows, vecs) if v]
                        if upd:
                            cur.executemany(
                                "UPDATE public.program_entities SET embedding_384 = %s::halfvec(384) WHERE entity_id = %s;",
                                upd,
                            )
                            counts["new_halfvec_384_embeddings"] += len(upd)
                            pg.commit()
                        print(f"[embed-v14] Entities 384-dim chunk {idx + len(chunk_rows)}/{len(ent_q)} embedded={len(upd)}", flush=True)
                        if not upd:
                            quota_hit = True
                            break

                # 3. Embed Policy Evidence Chunks (Clause-level PDF & Official Guidelines RAG)
                if not counts["halted_by_storage_guard"] and not quota_hit:
                    cur.execute(
                        """
                        SELECT chunk_id, section_label, chunk_text
                        FROM public.policy_evidence_chunks
                        WHERE embedding_384 IS NULL
                        ORDER BY (dedup_key IS NOT NULL) DESC, chunk_index ASC, chunk_id ASC
                        LIMIT %s;
                        """,
                        (CHUNKS_BATCH_LIMIT,),
                    )
                    chk_q = cur.fetchall()
                    for idx in range(0, len(chk_q), 80):
                        if get_db_size_mb(cur) >= MAX_DB_MB:
                            counts["halted_by_storage_guard"] = True
                            break
                        chunk_rows = chk_q[idx:idx + 80]
                        vecs = embed_texts_batch([f"[{r[1]}] {r[2]}" for r in chunk_rows], g_key, dim=384)
                        upd = [(_vec_literal(v), r[0]) for r, v in zip(chunk_rows, vecs) if v]
                        if upd:
                            cur.executemany(
                                "UPDATE public.policy_evidence_chunks SET embedding_384 = %s::halfvec(384) WHERE chunk_id = %s;",
                                upd,
                            )
                            counts["new_policy_chunk_embeddings"] += len(upd)
                            pg.commit()
                        print(f"[embed-v14] Chunks 384-dim chunk {idx + len(chunk_rows)}/{len(chk_q)} embedded={len(upd)}", flush=True)
                        if not upd:
                            quota_hit = True
                            break

                # Always top-up Cloudflare Vectorize from stored 384-dim opportunities (regardless of Gemini quota)
                if VECTORIZE_SYNC_LIMIT > len(vectorize_buffer):
                    seen_ids = {v["id"] for v in vectorize_buffer}
                    cur.execute(
                        """
                        SELECT dedup_key, embedding_384::TEXT, opportunity_name, category_l1, iso2, egypt_eligible, zero_barrier_flag, trust_rank
                        FROM public.opportunities
                        WHERE embedding_384 IS NOT NULL AND status <> 'expired'
                        ORDER BY trust_rank DESC, opportunity_score DESC
                        LIMIT %s;
                        """,
                        (VECTORIZE_SYNC_LIMIT,),
                    )
                    for r in cur.fetchall():
                        if r[0] in seen_ids:
                            continue
                        vals = _parse_pg_halfvec(r[1])
                        if vals and len(vals) == 384:
                            vectorize_buffer.append({
                                "id": r[0],
                                "values": vals,
                                "metadata": {
                                    "name": str(r[2] or "")[:120],
                                    "cat": str(r[3] or ""),
                                    "iso2": str(r[4] or "XX"),
                                    "egypt": str(r[5] or "Verify").lower() == "yes",
                                    "zb": bool(r[6]),
                                    "tr": int(r[7] or 75),
                                },
                            })

                if vectorize_buffer:
                    counts["cloudflare_vectorize_pushed"] = push_vectors_to_cloudflare_edge(vectorize_buffer[:VECTORIZE_SYNC_LIMIT])

                cur.execute("SELECT public.refresh_v10_materialized_views();")
                cur.execute("REFRESH MATERIALIZED VIEW public.mv_community_outcome_stats;")
                cur.execute("SELECT public.refresh_v14_telemetry_snapshot();")
                pg.commit()

                # 4. Verify v14 Deep Search RPC end-to-end with REAL query vector
                q_vecs = embed_texts_batch(["nursing medical scholarship egypt"], g_key, dim=384)
                q_lit = _vec_literal(q_vecs[0]) if (q_vecs and q_vecs[0]) else None
                cur.execute(
                    """
                    SELECT dedup_key, opportunity_name, category_l1, country, egypt_eligible, fee_usd, opportunity_score, rrf_score, eligibility_verdict
                    FROM public.ss_deep_search_v14('nursing medical scholarship egypt', %s::halfvec(384), NULL, NULL, FALSE, NULL, FALSE, 'EG', 23, 'undergraduate', 85.0, 5, 0);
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
                        "eligibility_verdict": r[8],
                    }
                    for r in cur.fetchall()
                ]
            else:
                cur.execute("SELECT public.refresh_v10_materialized_views();")
                cur.execute("REFRESH MATERIALIZED VIEW public.mv_community_outcome_stats;")
                cur.execute("SELECT public.refresh_v14_telemetry_snapshot();")
                pg.commit()

            cur.execute("SELECT COUNT(*) FROM public.opportunities WHERE embedding_384 IS NOT NULL;")
            counts["opportunities_384_count"] = int(cur.fetchone()[0] or 0)
            cur.execute("SELECT COUNT(*) FROM public.program_entities WHERE embedding_384 IS NOT NULL;")
            counts["entities_384_count"] = int(cur.fetchone()[0] or 0)
            cur.execute("SELECT COUNT(*) FROM public.policy_evidence_chunks WHERE embedding_384 IS NOT NULL;")
            counts["policy_chunks_384_count"] = int(cur.fetchone()[0] or 0)
            counts["db_size_mb"] = get_db_size_mb(cur)

    print(f"[embed-sync-v14] Completed: {counts}")
    return counts


if __name__ == "__main__":
    sync_all_to_supabase()
