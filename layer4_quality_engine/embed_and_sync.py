"""Layer 4 (v9): Stateful Gemini 768-dim Batch Embeddings + Supabase PostgreSQL/pgvector Queue Sync ($0)."""
import json
import os
import time
from pathlib import Path
import duckdb
import requests

LIVE_V6_PARQUET = Path(os.getenv("LIVE_PARQUET_PATH", "data/lakehouse/live_opportunities.parquet"))
V7_DIR = Path(os.getenv("V7_LAKEHOUSE_DIR", "data/lakehouse/v7"))
EMBED_BATCH_LIMIT = int(os.getenv("EMBED_BATCH_LIMIT", "250"))
UPSERT_OPP_LIMIT = int(os.getenv("UPSERT_OPP_LIMIT", "1000"))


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


def _to_pg_array(val) -> list[str]:
    if val is None:
        return []
    if isinstance(val, (list, tuple)):
        return [str(x) for x in val if x is not None]
    return [s.strip() for s in str(val).split("|") if s.strip()]


def sync_all_to_supabase(
    database_url: str = "",
    gemini_key: str = "",
    v6_parquet: Path = LIVE_V6_PARQUET,
    v7_dir: Path = V7_DIR,
) -> dict:
    db_url = (database_url or os.getenv("DATABASE_URL", "")).strip()
    g_key = (gemini_key or os.getenv("GEMINI_API_KEY", "")).strip()

    if not db_url:
        print("[embed-sync-v9] DATABASE_URL not set; skipping Supabase upsert.")
        return {"skipped": True, "reason": "DATABASE_URL not set"}

    import psycopg

    con = duckdb.connect()
    orgs_pq = v7_dir / "organizations.parquet"
    ents_pq = v7_dir / "program_entities.parquet"
    cycs_pq = v7_dir / "program_cycles.parquet"
    rules_pq = v7_dir / "eligibility_rules.parquet"

    counts = {
        "organizations": 0,
        "program_entities": 0,
        "program_cycles": 0,
        "eligibility_rules": 0,
        "opportunities": 0,
        "new_embeddings_generated": 0,
        "embeddings_count": 0,
    }
    ent_id_by_slug: dict[str, str] = {}
    cyc_id_by_slug: dict[str, str] = {}

    with psycopg.connect(db_url, autocommit=False) as pg:
        with pg.cursor() as cur:
            if orgs_pq.exists():
                org_rows = con.execute(
                    f"SELECT org_id, canonical_name, org_type, domain, country_iso2, official_url, trust_score FROM read_parquet('{orgs_pq.as_posix()}')"
                ).fetchall()
                org_params = [
                    (oid, cname, otype or "foundation", dom, (iso2 or "XX")[:2], url, int(trust or 85))
                    for oid, cname, otype, dom, iso2, url, trust in org_rows
                ]
                cur.executemany(
                    """
                    INSERT INTO public.organizations (org_id, canonical_name, org_type, domain, country_iso2, official_url, trust_score)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (org_id) DO UPDATE SET
                        canonical_name = EXCLUDED.canonical_name,
                        trust_score = EXCLUDED.trust_score,
                        updated_at = NOW();
                    """,
                    org_params,
                )
                counts["organizations"] = len(org_params)
                pg.commit()

            if ents_pq.exists():
                ent_rows = con.execute(
                    f"""
                    SELECT entity_id, slug, org_id, canonical_name, category_l1,
                           recurrence_pattern, typical_open_month, typical_close_month,
                           scam_risk_score, verified_tier
                    FROM read_parquet('{ents_pq.as_posix()}')
                    """
                ).fetchall()
                ent_params = []
                for eid, slug, oid, cname, cat_l1, recur, om, cm, scam, tier in ent_rows:
                    ent_id_by_slug[slug] = eid
                    ent_params.append((eid, slug, oid, cname, cat_l1, recur, om, cm, int(scam or 0), int(tier or 1)))
                cur.executemany(
                    """
                    INSERT INTO public.program_entities (
                        entity_id, slug, org_id, canonical_name, category_l1,
                        recurrence_pattern, typical_open_month, typical_close_month,
                        scam_risk_score, verified_tier
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (entity_id) DO UPDATE SET
                        canonical_name = EXCLUDED.canonical_name,
                        updated_at = NOW();
                    """,
                    ent_params,
                )
                counts["program_entities"] = len(ent_params)
                pg.commit()

            if cycs_pq.exists():
                cyc_rows = con.execute(
                    f"""
                    SELECT cycle_id, entity_id, cycle_label, status, official_apply_url,
                           content_sha256, last_http_status
                    FROM read_parquet('{cycs_pq.as_posix()}')
                    """
                ).fetchall()
                eid_to_slug = {e: s for s, e in ent_id_by_slug.items()}
                cyc_params = []
                for cid, eid, clabel, status, aurl, sha, http_st in cyc_rows:
                    if eid in eid_to_slug:
                        cyc_id_by_slug[eid_to_slug[eid]] = cid
                    cyc_params.append((cid, eid, clabel, status or "rolling", aurl, sha, http_st))
                cur.executemany(
                    """
                    INSERT INTO public.program_cycles (
                        cycle_id, entity_id, cycle_label, status, official_apply_url,
                        content_sha256, last_http_status, last_checked_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, NOW())
                    ON CONFLICT (cycle_id) DO UPDATE SET
                        status = EXCLUDED.status,
                        last_http_status = EXCLUDED.last_http_status,
                        content_sha256 = COALESCE(EXCLUDED.content_sha256, public.program_cycles.content_sha256),
                        last_checked_at = NOW(),
                        updated_at = NOW();
                    """,
                    cyc_params,
                )
                counts["program_cycles"] = len(cyc_params)
                pg.commit()

            if rules_pq.exists():
                rule_rows = con.execute(
                    f"""
                    SELECT rule_id, cycle_id, slug, eligible_iso2_allow, eligible_iso2_deny,
                           min_age, max_age, allowed_current_degrees, target_degrees,
                           min_gpa_percent, english_test_policy, min_ielts_score, tuition_pct,
                           monthly_stipend_usd, flights_covered, housing_covered, visa_covered,
                           health_insurance_covered, required_documents, evidence_quotes,
                           extraction_method, extraction_confidence
                    FROM read_parquet('{rules_pq.as_posix()}')
                    WHERE rule_id <> 'rule_placeholder'
                    """
                ).fetchall()
                rule_params = []
                for row in rule_rows:
                    (rid, cid, slug, allow_iso, deny_iso, min_a, max_a, curr_deg, targ_deg,
                     min_gpa, eng_pol, min_ielts, tui_pct, stipend, flights, housing,
                     visa, health, req_docs, quotes, method, conf) = row
                    real_cid = cyc_id_by_slug.get(slug, cid)
                    quotes_json = quotes if isinstance(quotes, str) else json.dumps(quotes or [])
                    rule_params.append((
                        rid, real_cid, _to_pg_array(allow_iso) or ["ALL"], _to_pg_array(deny_iso),
                        min_a, max_a, _to_pg_array(curr_deg) or ["open_any"], _to_pg_array(targ_deg) or ["open_any"],
                        min_gpa, eng_pol or "varies", min_ielts, tui_pct,
                        stipend, bool(flights), bool(housing), bool(visa),
                        bool(health), _to_pg_array(req_docs), quotes_json,
                        method or "rule_parser", float(conf or 0.5),
                    ))
                if rule_params:
                    cur.executemany(
                        """
                        INSERT INTO public.eligibility_rules (
                            rule_id, cycle_id, eligible_iso2_allow, eligible_iso2_deny,
                            min_age, max_age, allowed_current_degrees, target_degrees,
                            min_gpa_percent, english_test_policy, min_ielts_score, tuition_pct,
                            monthly_stipend_usd, flights_covered, housing_covered, visa_covered,
                            health_insurance_covered, required_documents, evidence_quotes,
                            extraction_method, extraction_confidence
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s)
                        ON CONFLICT (cycle_id) DO UPDATE SET
                            english_test_policy = EXCLUDED.english_test_policy,
                            tuition_pct = EXCLUDED.tuition_pct,
                            monthly_stipend_usd = EXCLUDED.monthly_stipend_usd,
                            required_documents = EXCLUDED.required_documents,
                            evidence_quotes = EXCLUDED.evidence_quotes,
                            extraction_method = EXCLUDED.extraction_method,
                            extraction_confidence = EXCLUDED.extraction_confidence,
                            updated_at = NOW();
                        """,
                        rule_params,
                    )
                    counts["eligibility_rules"] = len(rule_params)
                    pg.commit()

            if v6_parquet.exists():
                opp_rows = con.execute(
                    f"""
                    SELECT dedup_key, simhash64, id, source_provider, opportunity_name,
                           category_l1, track, fields_of_study, apply_with, education_level,
                           eligible_nationalities, egypt_eligible, ielts_req, gpa_heavy,
                           funding_type, funding, fee_usd, zero_barrier_flag, country,
                           iso2, region, delivery_mode, deadline, TRY_CAST(deadline_iso AS DATE),
                           TRY_CAST(days_to_deadline AS INTEGER), status, official_url,
                           funder_domain, source_trust, opportunity_score
                    FROM read_parquet('{v6_parquet.as_posix()}')
                    WHERE status <> 'expired'
                    ORDER BY zero_barrier_flag DESC, opportunity_score DESC
                    LIMIT {UPSERT_OPP_LIMIT}
                    """
                ).fetchall()
                opp_params = [
                    (
                        dkey, (sim64 or "0" * 16)[:16], oid, prov, oname,
                        cat_l1, trk, _to_pg_array(fos) or ["all_fields"], appw, _to_pg_array(edu) or ["open_any"],
                        _to_pg_array(nat) or ["VERIFY"], eg, ielts, gpa, ftype, fund, float(fee or 0.0),
                        bool(zb), cntry, (iso2 or "XX")[:2], reg, dmode, dl, dl_iso,
                        d_left, st, ourl, fdom, int(trust or 80), int(oscore or 50),
                    )
                    for (
                        dkey, sim64, oid, prov, oname, cat_l1, trk, fos, appw, edu,
                        nat, eg, ielts, gpa, ftype, fund, fee, zb, cntry,
                        iso2, reg, dmode, dl, dl_iso, d_left, st, ourl, fdom, trust, oscore
                    ) in opp_rows
                ]
                cur.executemany(
                    """
                    INSERT INTO public.opportunities (
                        dedup_key, simhash64, id, source_provider, opportunity_name,
                        category_l1, track, fields_of_study, apply_with, education_level,
                        eligible_nationalities, egypt_eligible, ielts_req, gpa_heavy,
                        funding_type, funding, fee_usd, zero_barrier_flag, country,
                        iso2, region, delivery_mode, deadline, deadline_iso,
                        days_to_deadline, status, official_url, funder_domain,
                        source_trust, opportunity_score
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (dedup_key) DO UPDATE SET
                        opportunity_score = EXCLUDED.opportunity_score,
                        status = EXCLUDED.status,
                        ingested_at = NOW();
                    """,
                    opp_params,
                )
                counts["opportunities"] = len(opp_params)
                pg.commit()

            # Stateful Embedding Queue: pull ONLY un-embedded program_entities + opportunities
            if g_key:
                cur.execute(
                    """
                    SELECT entity_id, canonical_name, category_l1, recurrence_pattern
                    FROM public.program_entities
                    WHERE embedding IS NULL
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
                        cur.executemany("UPDATE public.program_entities SET embedding = %s::vector WHERE entity_id = %s;", upd)
                        counts["new_embeddings_generated"] += len(upd)
                        pg.commit()

                cur.execute(
                    """
                    SELECT dedup_key, opportunity_name, category_l1, country, funding
                    FROM public.opportunities
                    WHERE status <> 'expired' AND embedding IS NULL
                    ORDER BY zero_barrier_flag DESC, opportunity_score DESC
                    LIMIT %s;
                    """,
                    (EMBED_BATCH_LIMIT,),
                )
                opp_q = cur.fetchall()
                if opp_q:
                    vecs = embed_texts_batch_768([f"{r[1]} | {r[2]} | {r[3]} | {r[4]}" for r in opp_q], g_key)
                    upd = [(_vec_literal(v), r[0]) for r, v in zip(opp_q, vecs) if v]
                    if upd:
                        cur.executemany("UPDATE public.opportunities SET embedding = %s::vector WHERE dedup_key = %s;", upd)
                        counts["new_embeddings_generated"] += len(upd)
                        pg.commit()

                cur.execute(
                    """
                    SELECT
                        (SELECT COUNT(*) FROM public.program_entities WHERE embedding IS NOT NULL) +
                        (SELECT COUNT(*) FROM public.opportunities WHERE embedding IS NOT NULL);
                    """
                )
                counts["embeddings_count"] = int(cur.fetchone()[0] or 0)

                q_vecs = embed_texts_batch_768(["fully funded master scholarship without IELTS for Egypt"], g_key)
                if q_vecs and q_vecs[0]:
                    cur.execute(
                        "SELECT dedup_key, opportunity_name, country, opportunity_score, similarity FROM public.match_opportunities(%s::vector, 5, false, false);",
                        (_vec_literal(q_vecs[0]),),
                    )
                    counts["match_opportunities_sample"] = [
                        {"dedup_key": r[0], "opportunity_name": r[1], "country": r[2], "score": r[3], "similarity": round(float(r[4]), 4)}
                        for r in cur.fetchall()
                    ]

    print(f"[embed-sync-v9] Synced to Supabase: {counts}")
    return counts


if __name__ == "__main__":
    sync_all_to_supabase()
