-- ============================================================================
-- Global Opportunities Wikipedia v13 — Sovereign Autonomous Infrastructure ($0/mo)
-- TrustRank + Scam-Shield + Immutable Revisions + Provenance Tiers
-- ============================================================================

ALTER TABLE public.opportunities
    ADD COLUMN IF NOT EXISTS provenance_tier TEXT NOT NULL DEFAULT 'TIER_2_VERIFIED_AGGREGATOR',
    ADD COLUMN IF NOT EXISTS discovery_source TEXT,
    ADD COLUMN IF NOT EXISTS trust_rank SMALLINT NOT NULL DEFAULT 75,
    ADD COLUMN IF NOT EXISTS scam_risk_flags TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    ADD COLUMN IF NOT EXISTS predicted_next_open_month SMALLINT,
    ADD COLUMN IF NOT EXISTS cycle_stability_score SMALLINT NOT NULL DEFAULT 85;

-- Immutable Wikipedia-Style Revisions Table (compact Hot subset; full history in Cold Parquet)
CREATE TABLE IF NOT EXISTS public.opportunity_revisions (
    revision_id               TEXT PRIMARY KEY,
    dedup_key                 TEXT NOT NULL,
    opportunity_name          TEXT NOT NULL DEFAULT '',
    source_provider           TEXT NOT NULL DEFAULT '',
    content_hash              TEXT NOT NULL,
    prev_content_hash         TEXT,
    changed_fields            TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    old_values                JSONB NOT NULL DEFAULT '{}'::JSONB,
    new_values                JSONB NOT NULL DEFAULT '{}'::JSONB,
    predicted_next_open_month SMALLINT,
    cycle_stability_score     SMALLINT NOT NULL DEFAULT 85,
    official_url              TEXT,
    detected_at               TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_opp_revisions_key_time
    ON public.opportunity_revisions (dedup_key, detected_at DESC);

ALTER TABLE public.opportunity_revisions ENABLE ROW LEVEL SECURITY;
GRANT SELECT ON public.opportunity_revisions TO anon, authenticated;
DROP POLICY IF EXISTS public_read_only_opportunity_revisions ON public.opportunity_revisions;
CREATE POLICY public_read_only_opportunity_revisions
    ON public.opportunity_revisions FOR SELECT TO anon, authenticated USING (true);

-- Backfill Provenance Tier & TrustRank cleanly on existing catalog rows
UPDATE public.opportunities
SET
    provenance_tier = CASE
        WHEN official_url ~* '\.(edu|gov|int|europa\.eu|un\.org|ac\.[a-z]{2}|edu\.[a-z]{2}|gov\.[a-z]{2})(/|$)'
             OR source_provider IN ('elite_wikidata_seed', 'drive_deep_sync', 'google_sheet_master', 'ror_registry', 'wikidata_sparql', 'nsf_awards', 'grants_gov', 'eu_funding_tenders', 'cordis_eu', 'ukri_gtr', 'nih_reporter')
            THEN 'TIER_1_OFFICIAL'
        ELSE COALESCE(NULLIF(provenance_tier, ''), 'TIER_2_VERIFIED_AGGREGATOR')
    END,
    trust_rank = CASE
        WHEN source_provider IN ('drive_deep_sync', 'elite_wikidata_seed', 'google_sheet_master') THEN GREATEST(trust_rank, 95)
        WHEN official_url ~* '\.(edu|gov|int|europa\.eu|un\.org|ac\.[a-z]{2}|edu\.[a-z]{2})(/|$)' THEN GREATEST(trust_rank, 92)
        WHEN COALESCE(restricted_domestic, FALSE) THEN LEAST(trust_rank, 65)
        ELSE COALESCE(trust_rank, source_trust, 75)
    END
WHERE provenance_tier = 'TIER_2_VERIFIED_AGGREGATOR'
  AND (
      official_url ~* '\.(edu|gov|int|europa\.eu|un\.org|ac\.[a-z]{2}|edu\.[a-z]{2}|gov\.[a-z]{2})(/|$)'
      OR source_provider IN ('elite_wikidata_seed', 'drive_deep_sync', 'google_sheet_master', 'ror_registry', 'wikidata_sparql', 'nsf_awards', 'grants_gov', 'eu_funding_tenders', 'cordis_eu', 'ukri_gtr', 'nih_reporter')
  );

-- Reclassify legacy jobs/internships mistakenly left in grants_funding & normalize remote boards
UPDATE public.opportunities
SET
    category_l1 = 'jobs_internships',
    delivery_mode = CASE
        WHEN LOWER(COALESCE(track, '')) = 'remote_job_internship'
          OR LOWER(COALESCE(source_provider, '')) IN ('remotive', 'remoteok', 'jobicy')
            THEN 'remote_online'
        ELSE delivery_mode
    END
WHERE category_l1 = 'grants_funding'
  AND (
      LOWER(COALESCE(track, '')) IN ('tech_internship', 'new_grad_tech', 'remote_job_internship', 'eu_job_internship', 'internship', 'humanitarian_job', 'jobs_internships')
      OR (
          opportunity_name ~* '\m(internship|internships|software engineer|new grad|developer intern|engineering intern)\M'
          AND opportunity_name !~* '\m(scholarship|scholarships|fellowship|fellowships|grant|grants|bursary|clinical trial)\M'
      )
  );

-- Upgrade Intent-Aware Hybrid Search RPC with TrustRank + Provenance + Scam-Shield Ranking
DROP FUNCTION IF EXISTS public.hybrid_search_opportunities(TEXT, halfvec, TEXT, TEXT, BOOLEAN, NUMERIC, BOOLEAN, INT, INT);

CREATE OR REPLACE FUNCTION public.hybrid_search_opportunities(
    query_text TEXT DEFAULT '',
    query_embedding halfvec(768) DEFAULT NULL,
    filter_category TEXT DEFAULT NULL,
    filter_country TEXT DEFAULT NULL,
    only_egypt BOOLEAN DEFAULT FALSE,
    max_fee_usd NUMERIC DEFAULT NULL,
    no_ielts_only BOOLEAN DEFAULT FALSE,
    limit_count INT DEFAULT 25,
    offset_count INT DEFAULT 0
)
RETURNS TABLE (
    dedup_key TEXT,
    id TEXT,
    opportunity_name TEXT,
    category_l1 TEXT,
    track TEXT,
    country TEXT,
    iso2 TEXT,
    funding_type TEXT,
    funding TEXT,
    fee_usd NUMERIC,
    ielts_req TEXT,
    egypt_eligible TEXT,
    zero_barrier_flag BOOLEAN,
    delivery_mode TEXT,
    deadline TEXT,
    deadline_iso DATE,
    status TEXT,
    official_url TEXT,
    funder_domain TEXT,
    source_provider TEXT,
    source_trust SMALLINT,
    opportunity_score SMALLINT,
    rrf_score DOUBLE PRECISION,
    total_matched BIGINT,
    restricted_domestic BOOLEAN,
    opportunity_type TEXT,
    provenance_tier TEXT,
    trust_rank SMALLINT,
    scam_risk_flags TEXT[],
    predicted_next_open_month SMALLINT,
    cycle_stability_score SMALLINT
)
LANGUAGE plpgsql
STABLE
SECURITY DEFINER
SET search_path = public
AS $$
#variable_conflict use_column
DECLARE
    v_q TEXT := NULLIF(TRIM(COALESCE(query_text, '')), '');
    v_ts_or TEXT := NULLIF(regexp_replace(TRIM(regexp_replace(COALESCE(query_text, ''), '[^a-zA-Z0-9\s]', ' ', 'g')), '\s+', ' | ', 'g'), '');
    v_cat TEXT := NULLIF(TRIM(COALESCE(filter_category, '')), '');
    v_cntry TEXT := NULLIF(UPPER(TRIM(COALESCE(filter_country, ''))), '');
    v_lim INT := GREATEST(1, LEAST(COALESCE(limit_count, 25), 200));
    v_off INT := GREATEST(0, COALESCE(offset_count, 0));
    v_intent_scholarship BOOLEAN := (COALESCE(query_text, '') ~* '(scholarship|scholarships|bursary|tuition|undergraduate|master|phd|fellowship|fully funded|منح|منحة|دراسة)');
    v_intent_course BOOLEAN := (COALESCE(query_text, '') ~* '(course|courses|mooc|training|bootcamp|opencourseware|tutorial|certification|python|كورس)');
    v_intent_volunteer BOOLEAN := (COALESCE(query_text, '') ~* '(volunteer|volunteering|solidarity|civic|humanitarian|تطوع)');
    v_intent_hackathon BOOLEAN := (COALESCE(query_text, '') ~* '(hackathon|hackathons|competition|contest|bounty|olympiad|challenge|prize)');
    v_intent_job BOOLEAN := (COALESCE(query_text, '') ~* '(intern|internship|internships|software|developer|new grad|engineer|career|job)');
    v_intent_remote BOOLEAN := (COALESCE(query_text, '') ~* '\m(remote|online|virtual)\M');
    v_intent_grant BOOLEAN := (COALESCE(query_text, '') ~* '\m(grant|grants|funding)\M');
    v_intent_clinical BOOLEAN := (COALESCE(query_text, '') ~* '(clinical\s+trial|clinical\s+research|randomized|nct0)');
    v_intent_egypt BOOLEAN := (COALESCE(query_text, '') ~* '(egypt|egyptian|mena|arab|africa|مصر)');
BEGIN
    IF v_q IS NULL AND query_embedding IS NULL THEN
        RETURN QUERY
        WITH mv_cnt AS (
            SELECT
                CASE
                    WHEN v_cntry IS NULL AND max_fee_usd IS NULL AND NOT no_ielts_only AND NOT only_egypt AND v_cat IS NULL
                        THEN COALESCE((SELECT SUM(total_count)::BIGINT FROM public.mv_category_stats), 0)
                    WHEN v_cntry IS NULL AND max_fee_usd IS NULL AND NOT no_ielts_only AND NOT only_egypt AND v_cat IS NOT NULL
                        THEN COALESCE((SELECT total_count::BIGINT FROM public.mv_category_stats WHERE category_l1 = v_cat), 0)
                    WHEN v_cntry IS NULL AND max_fee_usd IS NULL AND NOT no_ielts_only AND only_egypt AND v_cat IS NULL
                        THEN COALESCE((SELECT SUM(egypt_eligible_count)::BIGINT FROM public.mv_category_stats), 0)
                    WHEN v_cntry IS NULL AND max_fee_usd IS NULL AND NOT no_ielts_only AND only_egypt AND v_cat IS NOT NULL
                        THEN COALESCE((SELECT egypt_eligible_count::BIGINT FROM public.mv_category_stats WHERE category_l1 = v_cat), 0)
                    ELSE COALESCE((
                        SELECT COUNT(*)::BIGINT
                        FROM (
                            SELECT 1
                            FROM public.opportunities o2
                            WHERE o2.status <> 'expired' AND o2.category_l1 <> 'funder_graph'
                              AND (o2.deadline_iso IS NULL OR o2.deadline_iso >= CURRENT_DATE)
                              AND (v_cat IS NULL OR o2.category_l1 = v_cat)
                              AND (v_cntry IS NULL OR UPPER(o2.iso2::TEXT) = v_cntry OR UPPER(o2.country) LIKE '%' || v_cntry || '%')
                              AND (NOT only_egypt OR LOWER(o2.egypt_eligible) = 'yes')
                              AND (max_fee_usd IS NULL OR o2.fee_usd <= max_fee_usd)
                              AND (NOT no_ielts_only OR LOWER(o2.ielts_req) NOT LIKE 'yes%')
                            LIMIT 5000
                        ) sub
                    ), 0)
                END AS total_cnt
        ),
        browse_hits AS (
            SELECT o.*
            FROM public.opportunities o
            WHERE o.status <> 'expired' AND o.category_l1 <> 'funder_graph'
              AND (o.deadline_iso IS NULL OR o.deadline_iso >= CURRENT_DATE)
              AND (v_cat IS NULL OR o.category_l1 = v_cat)
              AND (v_cntry IS NULL OR UPPER(o.iso2::TEXT) = v_cntry OR UPPER(o.country) LIKE '%' || v_cntry || '%')
              AND (NOT only_egypt OR LOWER(o.egypt_eligible) = 'yes')
              AND (max_fee_usd IS NULL OR o.fee_usd <= max_fee_usd)
              AND (NOT no_ielts_only OR LOWER(o.ielts_req) NOT LIKE 'yes%')
            ORDER BY o.restricted_domestic ASC, o.opportunity_score DESC, o.source_trust DESC
            LIMIT v_lim OFFSET v_off
        )
        SELECT
            b.dedup_key, b.id, b.opportunity_name, b.category_l1, b.track,
            b.country, b.iso2::TEXT, b.funding_type, b.funding, b.fee_usd,
            b.ielts_req, b.egypt_eligible, b.zero_barrier_flag, b.delivery_mode,
            b.deadline, b.deadline_iso, b.status, b.official_url, b.funder_domain,
            b.source_provider, b.source_trust, b.opportunity_score,
            (COALESCE(b.opportunity_score, 50)::DOUBLE PRECISION / 100.0) AS rrf_score,
            GREATEST((SELECT total_cnt FROM mv_cnt), COUNT(*) OVER ()) AS total_matched,
            b.restricted_domestic, b.opportunity_type,
            b.provenance_tier, b.trust_rank, b.scam_risk_flags,
            b.predicted_next_open_month, b.cycle_stability_score
        FROM browse_hits b;
        RETURN;
    END IF;

    RETURN QUERY
    WITH fts_exact_hits AS (
        SELECT
            o.dedup_key,
            ROW_NUMBER() OVER (
                ORDER BY
                    (CASE
                        WHEN v_intent_scholarship AND o.category_l1 IN ('scholarships', 'fellowships_exchanges') AND NOT o.restricted_domestic THEN 0
                        WHEN v_intent_course AND o.category_l1 = 'courses_training' THEN 0
                        WHEN v_intent_volunteer AND o.category_l1 = 'volunteering_humanitarian' THEN 0
                        WHEN v_intent_hackathon AND o.category_l1 = 'hackathons_competitions' THEN 0
                        WHEN v_intent_job AND o.category_l1 = 'jobs_internships' THEN 0
                        WHEN NOT o.restricted_domestic AND o.category_l1 <> 'research_clinical' THEN 1
                        ELSE 2
                    END) ASC,
                    ts_rank_cd(o.search_tsv, websearch_to_tsquery('english', v_q)) DESC,
                    o.opportunity_score DESC
            ) AS r_exact
        FROM public.opportunities o
        WHERE v_q IS NOT NULL
          AND o.status <> 'expired' AND o.category_l1 <> 'funder_graph'
          AND (o.deadline_iso IS NULL OR o.deadline_iso >= CURRENT_DATE)
          AND (v_cat IS NULL OR o.category_l1 = v_cat)
          AND (v_cntry IS NULL OR UPPER(o.iso2::TEXT) = v_cntry OR UPPER(o.country) LIKE '%' || v_cntry || '%')
          AND (NOT only_egypt OR LOWER(o.egypt_eligible) = 'yes')
          AND (max_fee_usd IS NULL OR o.fee_usd <= max_fee_usd)
          AND (NOT no_ielts_only OR LOWER(o.ielts_req) NOT LIKE 'yes%')
          AND o.search_tsv @@ websearch_to_tsquery('english', v_q)
        LIMIT 160
    ),
    fts_or_hits AS (
        SELECT
            o.dedup_key,
            ROW_NUMBER() OVER (
                ORDER BY
                    (CASE
                        WHEN v_intent_scholarship AND o.category_l1 IN ('scholarships', 'fellowships_exchanges') AND NOT o.restricted_domestic THEN 0
                        WHEN v_intent_course AND o.category_l1 = 'courses_training' THEN 0
                        WHEN v_intent_volunteer AND o.category_l1 = 'volunteering_humanitarian' THEN 0
                        WHEN v_intent_hackathon AND o.category_l1 = 'hackathons_competitions' THEN 0
                        WHEN v_intent_job AND o.category_l1 = 'jobs_internships' THEN 0
                        WHEN NOT o.restricted_domestic AND o.category_l1 <> 'research_clinical' THEN 1
                        ELSE 2
                    END) ASC,
                    ts_rank_cd(o.search_tsv, to_tsquery('english', v_ts_or)) DESC,
                    o.opportunity_score DESC
            ) AS r_fts
        FROM public.opportunities o
        WHERE v_ts_or IS NOT NULL
          AND (SELECT COUNT(*) FROM fts_exact_hits) < 5
          AND o.status <> 'expired' AND o.category_l1 <> 'funder_graph'
          AND (o.deadline_iso IS NULL OR o.deadline_iso >= CURRENT_DATE)
          AND (v_cat IS NULL OR o.category_l1 = v_cat)
          AND (v_cntry IS NULL OR UPPER(o.iso2::TEXT) = v_cntry OR UPPER(o.country) LIKE '%' || v_cntry || '%')
          AND (NOT only_egypt OR LOWER(o.egypt_eligible) = 'yes')
          AND (max_fee_usd IS NULL OR o.fee_usd <= max_fee_usd)
          AND (NOT no_ielts_only OR LOWER(o.ielts_req) NOT LIKE 'yes%')
          AND o.search_tsv @@ to_tsquery('english', v_ts_or)
        LIMIT 220
    ),
    trgm_hits AS (
        SELECT
            o.dedup_key,
            ROW_NUMBER() OVER (ORDER BY similarity(o.opportunity_name, v_q) DESC, o.opportunity_score DESC) AS r_trgm
        FROM public.opportunities o
        WHERE v_q IS NOT NULL
          AND length(v_q) <= 22
          AND o.status <> 'expired' AND o.category_l1 <> 'funder_graph'
          AND (o.deadline_iso IS NULL OR o.deadline_iso >= CURRENT_DATE)
          AND (v_cat IS NULL OR o.category_l1 = v_cat)
          AND (v_cntry IS NULL OR UPPER(o.iso2::TEXT) = v_cntry OR UPPER(o.country) LIKE '%' || v_cntry || '%')
          AND (NOT only_egypt OR LOWER(o.egypt_eligible) = 'yes')
          AND (max_fee_usd IS NULL OR o.fee_usd <= max_fee_usd)
          AND (NOT no_ielts_only OR LOWER(o.ielts_req) NOT LIKE 'yes%')
          AND o.opportunity_name % v_q
        LIMIT 140
    ),
    vec_hits AS (
        SELECT
            o.dedup_key,
            ROW_NUMBER() OVER (ORDER BY o.embedding_halfvec <=> query_embedding) AS r_vec
        FROM public.opportunities o
        WHERE query_embedding IS NOT NULL
          AND o.embedding_halfvec IS NOT NULL
          AND o.status <> 'expired' AND o.category_l1 <> 'funder_graph'
          AND (o.deadline_iso IS NULL OR o.deadline_iso >= CURRENT_DATE)
          AND (v_cat IS NULL OR o.category_l1 = v_cat)
          AND (v_cntry IS NULL OR UPPER(o.iso2::TEXT) = v_cntry OR UPPER(o.country) LIKE '%' || v_cntry || '%')
          AND (NOT only_egypt OR LOWER(o.egypt_eligible) = 'yes')
          AND (max_fee_usd IS NULL OR o.fee_usd <= max_fee_usd)
          AND (NOT no_ielts_only OR LOWER(o.ielts_req) NOT LIKE 'yes%')
        ORDER BY o.embedding_halfvec <=> query_embedding
        LIMIT 180
    ),
    candidates AS (
        SELECT fe.dedup_key FROM fts_exact_hits fe
        UNION
        SELECT fo.dedup_key FROM fts_or_hits fo
        UNION
        SELECT tr.dedup_key FROM trgm_hits tr
        UNION
        SELECT vh.dedup_key FROM vec_hits vh
    ),
    scored AS (
        SELECT
            o.*,
            (
                COALESCE(2.2 / (60.0 + eh.r_exact), 0.0)
                + COALESCE(1.0 / (60.0 + fh.r_fts), 0.0)
                + COALESCE(0.7 / (60.0 + th.r_trgm), 0.0)
                + COALESCE(1.5 / (60.0 + vh.r_vec), 0.0)
                + (COALESCE(o.opportunity_score, 50)::DOUBLE PRECISION / 10000.0)
                + (CASE WHEN o.provenance_tier = 'TIER_1_OFFICIAL' THEN 0.03 * (COALESCE(o.trust_rank, 80)::DOUBLE PRECISION / 100.0) ELSE 0.0 END)
                + (CASE WHEN array_length(o.scam_risk_flags, 1) > 0 THEN -0.25 ELSE 0.0 END)
                + (CASE WHEN v_intent_scholarship AND o.category_l1 IN ('scholarships', 'fellowships_exchanges') THEN 0.22 ELSE 0.0 END)
                + (CASE WHEN v_intent_scholarship AND o.fee_usd = 0 AND (o.deadline_iso IS NULL OR o.deadline_iso >= CURRENT_DATE) THEN 0.05 ELSE 0.0 END)
                + (CASE WHEN v_intent_scholarship AND o.source_provider IN ('elite_wikidata_seed', 'drive_deep_sync') THEN 0.04 ELSE 0.0 END)
                + (CASE WHEN v_intent_scholarship AND o.category_l1 = 'research_clinical' THEN -0.45 ELSE 0.0 END)
                + (CASE WHEN v_intent_course AND o.category_l1 = 'courses_training' THEN 0.24 ELSE 0.0 END)
                + (CASE WHEN v_intent_course AND o.fee_usd = 0 AND o.category_l1 = 'courses_training' THEN 0.04 ELSE 0.0 END)
                + (CASE WHEN v_intent_course AND o.category_l1 = 'research_clinical' THEN -0.30 ELSE 0.0 END)
                + (CASE WHEN v_intent_volunteer AND o.category_l1 = 'volunteering_humanitarian' THEN 0.26 ELSE 0.0 END)
                + (CASE WHEN v_intent_volunteer AND o.category_l1 = 'research_clinical' THEN -0.30 ELSE 0.0 END)
                + (CASE WHEN v_intent_hackathon AND o.category_l1 = 'hackathons_competitions' THEN 0.26 ELSE 0.0 END)
                + (CASE WHEN v_intent_hackathon AND o.category_l1 = 'research_clinical' THEN -0.30 ELSE 0.0 END)
                + (CASE WHEN v_intent_job AND o.category_l1 = 'jobs_internships' THEN 0.24 ELSE 0.0 END)
                + (CASE WHEN v_intent_job AND o.category_l1 = 'grants_funding' AND NOT v_intent_grant THEN -0.15 ELSE 0.0 END)
                + (CASE WHEN v_intent_job AND o.category_l1 = 'research_clinical' THEN -0.30 ELSE 0.0 END)
                + (CASE WHEN v_intent_remote AND o.delivery_mode = 'remote_online' THEN 0.10 ELSE 0.0 END)
                + (CASE WHEN v_intent_clinical AND o.category_l1 IN ('research_clinical', 'fellowships_exchanges') THEN 0.16 ELSE 0.0 END)
                + (CASE WHEN (v_intent_egypt OR only_egypt) AND LOWER(o.egypt_eligible) = 'yes' THEN 0.15 ELSE 0.0 END)
                + (CASE WHEN (v_intent_egypt OR only_egypt) AND LOWER(o.egypt_eligible) = 'no' THEN -0.35 ELSE 0.0 END)
                + (CASE WHEN o.restricted_domestic AND NOT v_intent_clinical THEN -0.45 ELSE 0.0 END)
            ) AS rrf_score,
            COUNT(*) OVER () AS total_cnt
        FROM candidates c
        JOIN public.opportunities o ON o.dedup_key = c.dedup_key
        LEFT JOIN fts_exact_hits eh ON eh.dedup_key = c.dedup_key
        LEFT JOIN fts_or_hits fh ON fh.dedup_key = c.dedup_key
        LEFT JOIN trgm_hits th ON th.dedup_key = c.dedup_key
        LEFT JOIN vec_hits vh ON vh.dedup_key = c.dedup_key
    )
    SELECT
        s.dedup_key,
        s.id,
        s.opportunity_name,
        s.category_l1,
        s.track,
        s.country,
        s.iso2::TEXT,
        s.funding_type,
        s.funding,
        s.fee_usd,
        s.ielts_req,
        s.egypt_eligible,
        s.zero_barrier_flag,
        s.delivery_mode,
        s.deadline,
        s.deadline_iso,
        s.status,
        s.official_url,
        s.funder_domain,
        s.source_provider,
        s.source_trust,
        s.opportunity_score,
        s.rrf_score,
        s.total_cnt AS total_matched,
        s.restricted_domestic,
        s.opportunity_type,
        s.provenance_tier,
        s.trust_rank,
        s.scam_risk_flags,
        s.predicted_next_open_month,
        s.cycle_stability_score
    FROM scored s
    ORDER BY s.rrf_score DESC, s.opportunity_score DESC
    LIMIT v_lim
    OFFSET v_off;
END;
$$;

-- Include revisions_count in telemetry snapshot cleanly
CREATE OR REPLACE FUNCTION public.refresh_v11_evolution_snapshot()
RETURNS JSONB
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = public
AS $$
DECLARE
    v_opps_total BIGINT;
    v_live_open BIGINT;
    v_egypt_cnt BIGINT;
    v_zb_cnt BIGINT;
    v_countries BIGINT;
    v_orgs BIGINT;
    v_ents BIGINT;
    v_rules BIGINT;
    v_edges BIGINT;
    v_hv_opps BIGINT;
    v_hv_ents BIGINT;
    v_diffs BIGINT;
    v_revs BIGINT;
    v_db_bytes BIGINT;
    v_db_pretty TEXT;
    v_db_mb NUMERIC(10, 2);
    v_elig_cov NUMERIC(5, 2);
    v_hv_cov NUMERIC(5, 2);
    v_bench_score TEXT;
    v_payload JSONB;
BEGIN
    SELECT COUNT(*) INTO v_opps_total FROM public.opportunities;
    SELECT COUNT(*) INTO v_live_open FROM public.opportunities WHERE status <> 'expired' AND category_l1 <> 'funder_graph';
    SELECT COUNT(*) INTO v_egypt_cnt FROM public.opportunities WHERE status <> 'expired' AND category_l1 <> 'funder_graph' AND LOWER(egypt_eligible) = 'yes';
    SELECT COUNT(*) INTO v_zb_cnt FROM public.opportunities WHERE status <> 'expired' AND category_l1 <> 'funder_graph' AND zero_barrier_flag = TRUE;
    SELECT COUNT(DISTINCT NULLIF(iso2::TEXT, 'XX')) INTO v_countries FROM public.opportunities WHERE status <> 'expired' AND category_l1 <> 'funder_graph';
    SELECT COUNT(*) INTO v_orgs FROM public.organizations;
    SELECT COUNT(*) INTO v_ents FROM public.program_entities;
    SELECT COUNT(*) INTO v_rules FROM public.eligibility_rules;
    SELECT COUNT(*) INTO v_edges FROM public.master_graph_edges;
    SELECT COUNT(*) INTO v_hv_opps FROM public.opportunities WHERE embedding_halfvec IS NOT NULL;
    SELECT COUNT(*) INTO v_hv_ents FROM public.program_entities WHERE embedding_halfvec IS NOT NULL;
    SELECT COUNT(*) INTO v_diffs FROM public.opportunity_change_log;
    SELECT COUNT(*) INTO v_revs FROM public.opportunity_revisions;

    v_db_bytes := pg_database_size(current_database());
    v_db_pretty := pg_size_pretty(v_db_bytes);
    v_db_mb := ROUND((v_db_bytes::NUMERIC / (1024.0 * 1024.0)), 2);
    v_elig_cov := CASE WHEN v_ents > 0 THEN ROUND((v_rules::NUMERIC / v_ents::NUMERIC) * 100.0, 2) ELSE 0 END;
    v_hv_cov := CASE WHEN (v_live_open + v_ents) > 0 THEN ROUND(((v_hv_opps + v_hv_ents)::NUMERIC / (v_live_open + v_ents)::NUMERIC) * 100.0, 2) ELSE 0 END;

    SELECT COALESCE(relevance_benchmark_score, 'pending')
    INTO v_bench_score
    FROM public.system_telemetry_snapshot WHERE id = 1;
    v_bench_score := COALESCE(v_bench_score, 'pending');

    v_payload := jsonb_build_object(
        'db_size_bytes', v_db_bytes,
        'db_size_pretty', v_db_pretty,
        'db_size_mb', v_db_mb,
        'opportunities_count', v_opps_total,
        'live_open_count', v_live_open,
        'egypt_eligible_count', v_egypt_cnt,
        'zero_barrier_count', v_zb_cnt,
        'countries_covered', v_countries,
        'organizations_count', v_orgs,
        'entities_count', v_ents,
        'program_entities_count', v_ents,
        'eligibility_rules_count', v_rules,
        'eligibility_coverage_pct', v_elig_cov,
        'master_graph_edges_count', v_edges,
        'halfvec_opps_count', v_hv_opps,
        'opportunities_halfvec_count', v_hv_opps,
        'halfvec_entities_count', v_hv_ents,
        'entities_halfvec_count', v_hv_ents,
        'halfvec_coverage_pct', v_hv_cov,
        'change_log_count', v_diffs,
        'audit_diffs_count', v_diffs,
        'revisions_count', v_revs,
        'relevance_benchmark_score', v_bench_score,
        'last_sync_at', NOW()
    );

    INSERT INTO public.system_telemetry_snapshot (id, payload, updated_at)
    VALUES (1, v_payload, NOW())
    ON CONFLICT (id) DO UPDATE SET
        payload = EXCLUDED.payload,
        updated_at = NOW();

    RETURN v_payload;
END;
$$;

SELECT public.refresh_v10_materialized_views();
SELECT public.refresh_v11_evolution_snapshot();

GRANT EXECUTE ON FUNCTION public.hybrid_search_opportunities TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.get_v10_db_telemetry TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.get_v11_evolution_telemetry TO anon, authenticated;
