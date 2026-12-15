"""Layer 4 (v10): Hash-Based Incremental Delta-Sync & 380 MB Storage-Guarded Postgres Sync ($0)."""
import hashlib
import json
import os
from pathlib import Path
import duckdb

LIVE_V6_PARQUET = Path(os.getenv("LIVE_PARQUET_PATH", "data/lakehouse/live_opportunities.parquet"))
V7_DIR = Path(os.getenv("V7_LAKEHOUSE_DIR", "data/lakehouse/v7"))
V8_DIR = Path(os.getenv("V8_LAKEHOUSE_DIR", "data/lakehouse/v8"))
MAX_DB_MB = float(os.getenv("SUPABASE_MAX_DB_MB", "380.0"))
HOT_TIER_TARGET = int(os.getenv("HOT_TIER_TARGET", "28000"))
BATCH_SIZE = int(os.getenv("PG_SYNC_BATCH_SIZE", "2000"))

PRIORITY_CATEGORIES = (
    "scholarships",
    "fellowships_exchanges",
    "courses_training",
    "hackathons_competitions",
    "volunteering_humanitarian",
)


def compute_content_hash(row: tuple) -> str:
    # Hash mutable/important fields for SCD Type-2 delta detection
    payload = "|".join(str(x or "") for x in row)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:24]


def get_db_size_mb(cur) -> float:
    cur.execute("SELECT pg_database_size(current_database()) / (1024.0 * 1024.0);")
    return round(float(cur.fetchone()[0] or 0.0), 2)


def prune_stale_hot_opportunities(cur) -> int:
    """Prune expired rows and cap low-priority non-Egypt grants/clinical/jobs to keep Hot Tier < 380 MB."""
    total_deleted = 0
    cur.execute(
        """
        DELETE FROM public.opportunities
        WHERE (
            status = 'expired'
            OR (deadline_iso IS NOT NULL AND deadline_iso < CURRENT_DATE - INTERVAL '30 days')
        )
          AND LOWER(COALESCE(egypt_eligible, '')) <> 'yes'
          AND COALESCE(opportunity_score, 0) < 85
          AND category_l1 NOT IN (
              'scholarships', 'fellowships_exchanges', 'courses_training',
              'hackathons_competitions', 'volunteering_humanitarian'
          );
        """
    )
    total_deleted += max(0, int(cur.rowcount or 0))
    cur.execute(
        """
        WITH ranked_excess AS (
            SELECT dedup_key,
                   ROW_NUMBER() OVER (
                       PARTITION BY category_l1
                       ORDER BY opportunity_score DESC, source_trust DESC, dedup_key ASC
                   ) AS rn
            FROM public.opportunities
            WHERE category_l1 IN ('grants_funding', 'research_clinical', 'jobs_internships')
              AND LOWER(COALESCE(egypt_eligible, '')) <> 'yes'
              AND COALESCE(source_provider, '') NOT IN ('drive_deep_sync', 'google_sheet_master', 'elite_wikidata_seed')
        )
        DELETE FROM public.opportunities o
        USING ranked_excess r
        WHERE o.dedup_key = r.dedup_key
          AND (
              (o.category_l1 = 'grants_funding' AND r.rn > 4000)
              OR (o.category_l1 = 'research_clinical' AND r.rn > 2000)
              OR (o.category_l1 = 'jobs_internships' AND r.rn > 4000)
          );
        """
    )
    total_deleted += max(0, int(cur.rowcount or 0))
    return total_deleted


def _to_pg_array(val) -> list[str]:
    if val is None:
        return []
    if isinstance(val, (list, tuple)):
        return [str(x) for x in val if x is not None]
    return [s.strip() for s in str(val).split("|") if s.strip()]


def select_hot_tier_rows(con: duckdb.DuckDBPyConnection, pq_path: Path, target_total: int = HOT_TIER_TARGET) -> list[tuple]:
    cats_sql = ", ".join(f"'{c}'" for c in PRIORITY_CATEGORIES)
    cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{pq_path.as_posix()}')").fetchall()}
    rdom_expr = "COALESCE(TRY_CAST(restricted_domestic AS BOOLEAN), FALSE)" if "restricted_domestic" in cols else "FALSE"
    otype_expr = "COALESCE(opportunity_type, 'grant')" if "opportunity_type" in cols else "'grant'"
    ptier_expr = "COALESCE(provenance_tier, 'TIER_2_VERIFIED_AGGREGATOR')" if "provenance_tier" in cols else "'TIER_2_VERIFIED_AGGREGATOR'"
    dsrc_expr = "COALESCE(discovery_source, official_url)" if "discovery_source" in cols else "official_url"
    return con.execute(
        f"""
        WITH base AS (
            SELECT
                dedup_key, simhash64, id, source_provider, opportunity_name,
                category_l1, track, fields_of_study, apply_with, education_level,
                eligible_nationalities, egypt_eligible, ielts_req, gpa_heavy,
                funding_type, funding, fee_usd, zero_barrier_flag, country,
                iso2, region, delivery_mode, deadline, TRY_CAST(deadline_iso AS DATE) AS deadline_iso,
                TRY_CAST(days_to_deadline AS INTEGER) AS days_to_deadline, status,
                official_url, funder_domain, source_trust, opportunity_score,
                {rdom_expr} AS restricted_domestic,
                {otype_expr} AS opportunity_type,
                {ptier_expr} AS provenance_tier,
                {dsrc_expr} AS discovery_source,
                TRY_CAST(last_verified_utc AS TIMESTAMPTZ) AS last_verified_utc,
                TRY_CAST(ingested_at AS TIMESTAMPTZ) AS ingested_at,
                CASE
                    WHEN source_provider IN ('drive_deep_sync', 'google_sheet_master', 'elite_wikidata_seed') THEN 0
                    WHEN LOWER(COALESCE(egypt_eligible, '')) = 'yes' THEN 1
                    WHEN category_l1 IN ({cats_sql}) THEN 2
                    ELSE 3
                END AS tier_rank
            FROM read_parquet('{pq_path.as_posix()}')
            WHERE status <> 'expired' AND category_l1 <> 'funder_graph'
        ),
        tier_all AS (
            SELECT * FROM base WHERE tier_rank IN (0, 1, 2)
        ),
        tier_rest AS (
            SELECT * FROM base WHERE tier_rank = 3
            QUALIFY ROW_NUMBER() OVER (PARTITION BY category_l1 ORDER BY opportunity_score DESC, source_trust DESC) <= 5000
        )
        SELECT
            dedup_key, simhash64, id, source_provider, opportunity_name,
            category_l1, track, fields_of_study, apply_with, education_level,
            eligible_nationalities, egypt_eligible, ielts_req, gpa_heavy,
            funding_type, funding, fee_usd, zero_barrier_flag, country,
            iso2, region, delivery_mode, deadline, deadline_iso,
            days_to_deadline, status, official_url, funder_domain,
            source_trust, opportunity_score, restricted_domestic, opportunity_type,
            provenance_tier, discovery_source,
            last_verified_utc, ingested_at
        FROM (
            SELECT * FROM tier_all
            UNION ALL
            SELECT * FROM tier_rest
        )
        ORDER BY tier_rank ASC, opportunity_score DESC
        LIMIT {max(target_total, 25000)}
        """
    ).fetchall()


def sync_to_postgres(
    database_url: str = "",
    v6_parquet: Path = LIVE_V6_PARQUET,
    v7_dir: Path = V7_DIR,
    v8_dir: Path = V8_DIR,
) -> dict:
    db_url = (database_url or os.getenv("DATABASE_URL", "")).strip()
    if not db_url:
        print("[sync-v10] DATABASE_URL not set; skipping PostgreSQL/Supabase sync.")
        return {"skipped": True}

    import psycopg

    con = duckdb.connect()
    stats = {
        "organizations": 0,
        "program_entities": 0,
        "program_cycles": 0,
        "eligibility_rules": 0,
        "master_graph_edges": 0,
        "opportunities_delta_upserted": 0,
        "opportunities_unchanged_skipped": 0,
        "hot_pruned_stale": 0,
        "halted_by_storage_guard": False,
        "db_size_mb": 0.0,
    }

    with psycopg.connect(db_url, autocommit=False) as pg:
        with pg.cursor() as cur:
            db_mb = get_db_size_mb(cur)
            print(f"[sync-v10] Initial Supabase DB size: {db_mb:.2f} MB (guard cap={MAX_DB_MB:.0f} MB)")
            stats["hot_pruned_stale"] = prune_stale_hot_opportunities(cur)
            pg.commit()

            # 1. Sync 100% of Knowledge Graph tables
            orgs_pq = v7_dir / "organizations.parquet"
            if orgs_pq.exists():
                rows = con.execute(
                    f"SELECT org_id, canonical_name, org_type, domain, country_iso2, official_url, trust_score FROM read_parquet('{orgs_pq.as_posix()}')"
                ).fetchall()
                cur.executemany(
                    """
                    INSERT INTO public.organizations (org_id, canonical_name, org_type, domain, country_iso2, official_url, trust_score)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (org_id) DO UPDATE SET
                        canonical_name = EXCLUDED.canonical_name,
                        trust_score = EXCLUDED.trust_score,
                        updated_at = NOW();
                    """,
                    [(r[0], r[1], r[2] or "foundation", r[3], (r[4] or "XX")[:2], r[5], int(r[6] or 85)) for r in rows],
                )
                stats["organizations"] = len(rows)
                pg.commit()

            ents_pq = v7_dir / "program_entities.parquet"
            ent_id_by_slug: dict[str, str] = {}
            if ents_pq.exists():
                rows = con.execute(
                    f"SELECT entity_id, slug, org_id, canonical_name, category_l1, recurrence_pattern, typical_open_month, typical_close_month, scam_risk_score, verified_tier FROM read_parquet('{ents_pq.as_posix()}')"
                ).fetchall()
                for r in rows:
                    ent_id_by_slug[r[1]] = r[0]
                cur.executemany(
                    """
                    INSERT INTO public.program_entities (entity_id, slug, org_id, canonical_name, category_l1, recurrence_pattern, typical_open_month, typical_close_month, scam_risk_score, verified_tier)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (entity_id) DO UPDATE SET canonical_name = EXCLUDED.canonical_name, updated_at = NOW();
                    """,
                    [(r[0], r[1], r[2], r[3], r[4], r[5], r[6], r[7], int(r[8] or 0), int(r[9] or 1)) for r in rows],
                )
                stats["program_entities"] = len(rows)
                pg.commit()

            cycs_pq = v7_dir / "program_cycles.parquet"
            cyc_id_by_slug: dict[str, str] = {}
            eid_to_slug = {v: k for k, v in ent_id_by_slug.items()}
            if cycs_pq.exists():
                rows = con.execute(
                    f"SELECT cycle_id, entity_id, cycle_label, status, official_apply_url, content_sha256, last_http_status FROM read_parquet('{cycs_pq.as_posix()}')"
                ).fetchall()
                for r in rows:
                    if r[1] in eid_to_slug:
                        cyc_id_by_slug[eid_to_slug[r[1]]] = r[0]
                cur.executemany(
                    """
                    INSERT INTO public.program_cycles (cycle_id, entity_id, cycle_label, status, official_apply_url, content_sha256, last_http_status, last_checked_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, NOW())
                    ON CONFLICT (cycle_id) DO UPDATE SET status = EXCLUDED.status, last_http_status = EXCLUDED.last_http_status, updated_at = NOW();
                    """,
                    [(r[0], r[1], r[2], r[3] or "rolling", r[4], r[5], r[6]) for r in rows],
                )
                stats["program_cycles"] = len(rows)
                pg.commit()

            rules_pq = v7_dir / "eligibility_rules.parquet"
            if rules_pq.exists():
                rows = con.execute(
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
                if rows:
                    params = []
                    for r in rows:
                        quotes_json = r[19] if isinstance(r[19], str) else json.dumps(r[19] or [])
                        params.append((
                            r[0], cyc_id_by_slug.get(r[2], r[1]), _to_pg_array(r[3]) or ["ALL"], _to_pg_array(r[4]),
                            r[5], r[6], _to_pg_array(r[7]) or ["open_any"], _to_pg_array(r[8]) or ["open_any"],
                            r[9], r[10] or "varies", r[11], r[12], r[13], bool(r[14]), bool(r[15]), bool(r[16]),
                            bool(r[17]), _to_pg_array(r[18]), quotes_json, r[20] or "rule_parser", float(r[21] or 0.5),
                        ))
                    cur.executemany(
                        """
                        INSERT INTO public.eligibility_rules (
                            rule_id, cycle_id, eligible_iso2_allow, eligible_iso2_deny, min_age, max_age,
                            allowed_current_degrees, target_degrees, min_gpa_percent, english_test_policy,
                            min_ielts_score, tuition_pct, monthly_stipend_usd, flights_covered, housing_covered,
                            visa_covered, health_insurance_covered, required_documents, evidence_quotes,
                            extraction_method, extraction_confidence
                        )
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s,%s)
                        ON CONFLICT (cycle_id) DO UPDATE SET
                            english_test_policy = EXCLUDED.english_test_policy,
                            tuition_pct = EXCLUDED.tuition_pct,
                            monthly_stipend_usd = EXCLUDED.monthly_stipend_usd,
                            required_documents = EXCLUDED.required_documents,
                            evidence_quotes = EXCLUDED.evidence_quotes,
                            extraction_confidence = EXCLUDED.extraction_confidence,
                            updated_at = NOW();
                        """,
                        params,
                    )
                    stats["eligibility_rules"] = len(params)
                    pg.commit()

            edges_pq = v8_dir / "master_graph_edges.parquet"
            if edges_pq.exists():
                erows = con.execute(
                    f"SELECT source_node, edge_type, target_node, weight, provenance_url FROM read_parquet('{edges_pq.as_posix()}')"
                ).fetchall()
                edge_params = []
                for s, et, t, w, p in erows:
                    eid = hashlib.sha256(f"{s}|{et}|{t}".encode("utf-8")).hexdigest()[:24]
                    edge_params.append((eid, s, et, t, float(w or 1.0), p or ""))
                for i in range(0, len(edge_params), BATCH_SIZE):
                    cur.executemany(
                        """
                        INSERT INTO public.master_graph_edges (edge_id, source_node, edge_type, target_node, weight, provenance_url)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (edge_id) DO UPDATE SET weight = EXCLUDED.weight, updated_at = NOW();
                        """,
                        edge_params[i:i + BATCH_SIZE],
                    )
                    pg.commit()
                stats["master_graph_edges"] = len(edge_params)

            # 2. Hash-based Incremental Delta-Sync for 25,000+ Stratified Hot Tier
            if v6_parquet.exists():
                cur.execute("SELECT dedup_key, content_hash FROM public.opportunities WHERE content_hash IS NOT NULL;")
                existing_hashes = {r[0]: r[1] for r in cur.fetchall()}

                trust_map: dict[str, tuple[int, list[str]]] = {}
                trust_pq = Path("data/lakehouse/v13/trust_scores.parquet")
                if trust_pq.exists():
                    for dk, tr, fl in con.execute(f"SELECT dedup_key, trust_rank, scam_risk_flags FROM read_parquet('{trust_pq.as_posix()}')").fetchall():
                        trust_map[dk] = (int(tr or 75), list(fl or []))

                hot_rows = select_hot_tier_rows(con, v6_parquet, target_total=HOT_TIER_TARGET)
                delta_params = []
                for row in hot_rows:
                    (
                        dkey, sim64, oid, prov, oname, cat_l1, trk, fos, appw, edu,
                        nat, eg, ielts, gpa, ftype, fund, fee, zb, cntry,
                        iso2, reg, dmode, dl, dl_iso, d_left, st, ourl, fdom, trust, oscore, rdom, otype, ptier, dsrc, lv_utc, ing_at
                    ) = row
                    tr_val, risk_flags = trust_map.get(dkey, (int(trust or 75), []))
                    chash = compute_content_hash((oname, cat_l1, egypt := eg, ielts, ftype, fund, fee, dl, dl_iso, st, ourl, oscore, bool(rdom), otype, ptier, tr_val))
                    if existing_hashes.get(dkey) == chash:
                        stats["opportunities_unchanged_skipped"] += 1
                        continue
                    elig_json = json.dumps({
                        "egypt_eligible": egypt,
                        "ielts_req": ielts,
                        "gpa_heavy": gpa,
                        "education_level": _to_pg_array(edu),
                        "fields_of_study": _to_pg_array(fos),
                        "delivery_mode": dmode,
                        "restricted_domestic": bool(rdom),
                        "opportunity_type": otype,
                    })
                    delta_params.append((
                        dkey, (sim64 or "0" * 16)[:16], oid, prov, oname, cat_l1, trk,
                        _to_pg_array(fos) or ["all_fields"], appw, _to_pg_array(edu) or ["open_any"],
                        _to_pg_array(nat) or ["VERIFY"], eg, ielts, gpa, ftype, fund, float(fee or 0.0),
                        bool(zb), cntry, (iso2 or "XX")[:2], reg, dmode, dl, dl_iso, d_left, st,
                        ourl, fdom, int(trust or 80), int(oscore or 50), chash, elig_json,
                        bool(rdom), str(otype or "grant"), str(ptier or "TIER_2_VERIFIED_AGGREGATOR"),
                        str(dsrc or ourl or ""), int(tr_val), risk_flags,
                    ))

                for i in range(0, len(delta_params), BATCH_SIZE):
                    cur_mb = get_db_size_mb(cur)
                    if cur_mb >= MAX_DB_MB:
                        print(f"[sync-v10] Storage Guard triggered at {cur_mb:.2f} MB >= {MAX_DB_MB:.0f} MB; halting expansion cleanly.")
                        stats["halted_by_storage_guard"] = True
                        break
                    batch = delta_params[i:i + BATCH_SIZE]
                    cur.executemany(
                        """
                        INSERT INTO public.opportunities (
                            dedup_key, simhash64, id, source_provider, opportunity_name,
                            category_l1, track, fields_of_study, apply_with, education_level,
                            eligible_nationalities, egypt_eligible, ielts_req, gpa_heavy,
                            funding_type, funding, fee_usd, zero_barrier_flag, country,
                            iso2, region, delivery_mode, deadline, deadline_iso,
                            days_to_deadline, status, official_url, funder_domain,
                            source_trust, opportunity_score, content_hash, eligibility_json,
                            restricted_domestic, opportunity_type, provenance_tier,
                            discovery_source, trust_rank, scam_risk_flags
                        )
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s,%s,%s,%s,%s,%s)
                        ON CONFLICT (dedup_key) DO UPDATE SET
                            opportunity_name = EXCLUDED.opportunity_name,
                            category_l1 = EXCLUDED.category_l1,
                            track = EXCLUDED.track,
                            egypt_eligible = EXCLUDED.egypt_eligible,
                            funding_type = EXCLUDED.funding_type,
                            funding = EXCLUDED.funding,
                            fee_usd = EXCLUDED.fee_usd,
                            zero_barrier_flag = EXCLUDED.zero_barrier_flag,
                            deadline = EXCLUDED.deadline,
                            deadline_iso = EXCLUDED.deadline_iso,
                            days_to_deadline = EXCLUDED.days_to_deadline,
                            status = EXCLUDED.status,
                            official_url = EXCLUDED.official_url,
                            opportunity_score = EXCLUDED.opportunity_score,
                            content_hash = EXCLUDED.content_hash,
                            eligibility_json = EXCLUDED.eligibility_json,
                            restricted_domestic = EXCLUDED.restricted_domestic,
                            opportunity_type = EXCLUDED.opportunity_type,
                            provenance_tier = EXCLUDED.provenance_tier,
                            discovery_source = EXCLUDED.discovery_source,
                            trust_rank = EXCLUDED.trust_rank,
                            scam_risk_flags = EXCLUDED.scam_risk_flags,
                            ingested_at = NOW();
                        """,
                        batch,
                    )
                    pg.commit()
                    stats["opportunities_delta_upserted"] += len(batch)

            rev_pq = Path("data/archive/opportunity_revisions.parquet")
            if rev_pq.exists() and get_db_size_mb(cur) < MAX_DB_MB:
                rrows = con.execute(
                    f"""
                    SELECT revision_id, dedup_key, opportunity_name, source_provider,
                           content_hash, prev_content_hash, changed_fields, old_values,
                           new_values, predicted_next_open_month, cycle_stability_score,
                           official_url, TRY_CAST(detected_at AS TIMESTAMPTZ)
                    FROM read_parquet('{rev_pq.as_posix()}')
                    ORDER BY detected_at DESC
                    LIMIT 500
                    """
                ).fetchall()
                if rrows:
                    cur.executemany(
                        """
                        INSERT INTO public.opportunity_revisions (
                            revision_id, dedup_key, opportunity_name, source_provider,
                            content_hash, prev_content_hash, changed_fields, old_values,
                            new_values, predicted_next_open_month, cycle_stability_score,
                            official_url, detected_at
                        )
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s::jsonb,%s,%s,%s,%s)
                        ON CONFLICT (revision_id) DO NOTHING;
                        """,
                        [
                            (
                                r[0], r[1], r[2] or "", r[3] or "", r[4] or "", r[5] or "",
                                json.loads(r[6]) if isinstance(r[6], str) else (list(r[6]) if r[6] else []),
                                r[7] if isinstance(r[7], str) else json.dumps(r[7] or {}),
                                r[8] if isinstance(r[8], str) else json.dumps(r[8] or {}),
                                r[9], int(r[10] or 85), r[11] or "", r[12],
                            )
                            for r in rrows if r[0]
                        ],
                    )
                    pg.commit()

            cur.execute("SELECT public.refresh_v10_materialized_views();")
            cur.execute("SELECT public.refresh_v14_telemetry_snapshot();")
            pg.commit()
            stats["db_size_mb"] = get_db_size_mb(cur)

    print(f"[sync-v10] Completed: {stats}")
    return stats


if __name__ == "__main__":
    sync_to_postgres()
