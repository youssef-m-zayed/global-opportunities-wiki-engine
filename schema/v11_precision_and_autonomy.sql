-- ============================================================================
-- Global Opportunities Wikipedia v11 — Precision, Quarantine & Autonomy ($0/mo)
-- PostgreSQL 17 + pgvector 0.8+ (halfvec + HNSW) + pg_trgm + Instant Telemetry
-- ============================================================================

-- LAYER 1: Hygiene Columns, ClinicalTrials Quarantine & Domestic Restriction Flag
ALTER TABLE public.opportunities
    ADD COLUMN IF NOT EXISTS restricted_domestic BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS opportunity_type TEXT NOT NULL DEFAULT 'grant';

-- Temporarily suppress non-schema bulk cleanup audit noise only by updating hygiene fields
-- (trg_opportunity_change_log watches deadline_iso, funding, fee_usd, status, official_url)

-- 1A. ClinicalTrials Quarantine: move all ClinicalTrials & trial study titles to research_clinical <= 65
UPDATE public.opportunities
SET
    category_l1 = 'research_clinical',
    track = 'clinical_trial',
    opportunity_type = 'clinical_trial',
    zero_barrier_flag = FALSE,
    opportunity_score = LEAST(COALESCE(opportunity_score, 65), 65)
WHERE (
    official_url ILIKE '%clinicaltrials.gov%'
    OR source_provider = 'clinical_trials'
    OR track IN ('clinical_trial', 'clinical_research_graph')
    OR (
        opportunity_name ~* '(randomized\s+(?:controlled\s+)?trial|phase\s+(?:i{1,3}|iv|[1-4])(?:\s*/\s*(?:i{1,3}|iv|[1-4]))?\b|clinical\s+trial|placebo|cohort\s+study|double[- ]blind|^(?:evaluation\s+of|comparing(?:\s+of)?|comparison\s+of|efficacy\s+of|safety\s+of|effect\s+of)\b)'
        AND opportunity_name !~* '\b(scholarship|scholarships|fellowship|fellowships|bursary|tuition waiver|grant funding award)\b'
    )
)
AND (
    category_l1 <> 'research_clinical'
    OR COALESCE(opportunity_score, 100) > 65
    OR opportunity_type <> 'clinical_trial'
);

-- 1B. Domestic / Military Restriction Flagging: flag DoD / Naval / US-only & cap global student rank
UPDATE public.opportunities
SET
    restricted_domestic = TRUE,
    opportunity_type = CASE WHEN category_l1 = 'grants_funding' THEN 'domestic_grant' ELSE opportunity_type END,
    egypt_eligible = 'No',
    zero_barrier_flag = FALSE,
    opportunity_score = LEAST(COALESCE(opportunity_score, 70), 70)
WHERE (
    opportunity_name ~* '\b(naval medical research|naval research|department of defense|u\.?s\.?\s+army|army research|air force research|darpa|\bdod\b|us citizens only|u\.?s\.?\s+citizens only|citizens of the united states only|for u\.?s\.?\s+nationals only|domestic applicants only|u\.?s\.?\s+residents only|federal defense contract)\b'
    OR (
        eligible_nationalities = ARRAY['US']::TEXT[]
        AND NOT ('ALL' = ANY(eligible_nationalities))
    )
)
AND (
    restricted_domestic = FALSE
    OR LOWER(egypt_eligible) <> 'no'
    OR COALESCE(opportunity_score, 100) > 70
);

-- 1C. Backfill opportunity_type consistently across non-clinical / non-restricted rows
UPDATE public.opportunities
SET opportunity_type = CASE
    WHEN category_l1 = 'scholarships' THEN 'scholarship'
    WHEN category_l1 = 'fellowships_exchanges' THEN 'fellowship'
    WHEN category_l1 = 'courses_training' THEN 'course'
    WHEN category_l1 = 'hackathons_competitions' THEN 'hackathon'
    WHEN category_l1 = 'volunteering_humanitarian' THEN 'volunteering'
    WHEN category_l1 = 'jobs_internships' THEN 'job_internship'
    WHEN category_l1 = 'research_clinical' THEN 'clinical_research'
    WHEN category_l1 = 'funder_graph' THEN 'funder_graph'
    WHEN restricted_domestic THEN 'domestic_grant'
    ELSE 'grant'
END
WHERE opportunity_type = 'grant'
  AND category_l1 <> 'grants_funding';

-- 1D. Ensure strict egypt_eligible normalization where domestic restrictions leaked Yes
UPDATE public.opportunities
SET
    egypt_eligible = 'No',
    zero_barrier_flag = FALSE
WHERE restricted_domestic = TRUE
  AND LOWER(egypt_eligible) <> 'no';

CREATE INDEX IF NOT EXISTS idx_opp_restricted_cat_score
    ON public.opportunities (restricted_domestic, category_l1, opportunity_score DESC)
    WHERE status <> 'expired';

CREATE INDEX IF NOT EXISTS idx_opp_browse_fast_v11
    ON public.opportunities (restricted_domestic ASC, opportunity_score DESC, source_trust DESC)
    WHERE status <> 'expired' AND category_l1 <> 'funder_graph';

-- LAYER 2: Instant Zero-500 System Telemetry Snapshot Table & Evolution RPC
CREATE TABLE IF NOT EXISTS public.system_telemetry_snapshot (
    id                          SMALLINT PRIMARY KEY DEFAULT 1,
    payload                     JSONB NOT NULL DEFAULT '{}'::JSONB,
    relevance_benchmark_score   TEXT NOT NULL DEFAULT 'pending',
    relevance_details           JSONB NOT NULL DEFAULT '{}'::JSONB,
    connector_health            JSONB NOT NULL DEFAULT '{"status":"HEALTHY"}'::JSONB,
    updated_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE public.system_telemetry_snapshot ENABLE ROW LEVEL SECURITY;
GRANT SELECT ON public.system_telemetry_snapshot TO anon, authenticated;
DROP POLICY IF EXISTS public_read_only_system_telemetry_snapshot ON public.system_telemetry_snapshot;
CREATE POLICY public_read_only_system_telemetry_snapshot
    ON public.system_telemetry_snapshot FOR SELECT TO anon, authenticated USING (true);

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

-- Replace slow cold-start COUNT(*) RPC with < 5ms MV + snapshot reader (zero 500s)
CREATE OR REPLACE FUNCTION public.get_v11_evolution_telemetry()
RETURNS JSONB
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = public
AS $$
WITH snap AS (
    SELECT payload, relevance_benchmark_score, relevance_details, connector_health, updated_at
    FROM public.system_telemetry_snapshot
    WHERE id = 1
),
mv_agg AS (
    SELECT
        COALESCE(SUM(total_count), 0)::BIGINT AS mv_live,
        COALESCE(SUM(egypt_eligible_count), 0)::BIGINT AS mv_egypt,
        COALESCE(SUM(zero_fee_count), 0)::BIGINT AS mv_zero_fee
    FROM public.mv_category_stats
),
rel_est AS (
    SELECT
        COALESCE((SELECT reltuples::BIGINT FROM pg_class WHERE oid = 'public.opportunities'::regclass), 0) AS est_opps,
        COALESCE((SELECT reltuples::BIGINT FROM pg_class WHERE oid = 'public.program_entities'::regclass), 0) AS est_ents,
        COALESCE((SELECT reltuples::BIGINT FROM pg_class WHERE oid = 'public.eligibility_rules'::regclass), 0) AS est_rules,
        COALESCE((SELECT reltuples::BIGINT FROM pg_class WHERE oid = 'public.master_graph_edges'::regclass), 0) AS est_edges
)
SELECT
    COALESCE((SELECT payload FROM snap), jsonb_build_object(
        'opportunities_count', (SELECT est_opps FROM rel_est),
        'live_open_count', (SELECT mv_live FROM mv_agg),
        'egypt_eligible_count', (SELECT mv_egypt FROM mv_agg),
        'zero_barrier_count', (SELECT mv_zero_fee FROM mv_agg),
        'entities_count', (SELECT est_ents FROM rel_est),
        'program_entities_count', (SELECT est_ents FROM rel_est),
        'eligibility_rules_count', (SELECT est_rules FROM rel_est),
        'master_graph_edges_count', (SELECT est_edges FROM rel_est),
        'halfvec_opps_count', 0,
        'opportunities_halfvec_count', 0,
        'halfvec_entities_count', 0,
        'entities_halfvec_count', 0,
        'change_log_count', 0,
        'audit_diffs_count', 0
    )) || jsonb_build_object(
        'db_size_bytes', pg_database_size(current_database()),
        'db_size_pretty', pg_size_pretty(pg_database_size(current_database())),
        'db_size_mb', ROUND((pg_database_size(current_database())::NUMERIC / (1024.0 * 1024.0)), 2),
        'relevance_benchmark_score', COALESCE((SELECT relevance_benchmark_score FROM snap), 'pending'),
        'relevance_details', COALESCE((SELECT relevance_details FROM snap), '{}'::JSONB),
        'connector_health', COALESCE((SELECT connector_health FROM snap), '{"status":"HEALTHY"}'::JSONB),
        'snapshot_updated_at', (SELECT updated_at FROM snap)
    );
$$;

CREATE OR REPLACE FUNCTION public.get_v10_db_telemetry()
RETURNS JSONB
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = public
AS $$
SELECT public.get_v11_evolution_telemetry();
$$;

-- Upgrade v11 Intent-Aware Enterprise Hybrid Search RPC (fts_exact + fts_or + trigram + halfvec RRF)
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
    opportunity_type TEXT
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
    v_intent_clinical BOOLEAN := (COALESCE(query_text, '') ~* '(clinical\s+trial|clinical\s+research|randomized|nct0)');
    v_intent_egypt BOOLEAN := (COALESCE(query_text, '') ~* '(egypt|egyptian|mena|arab|africa|مصر)');
BEGIN
    -- Fast indexed browse branch when no search query / vector is supplied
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
            b.restricted_domestic, b.opportunity_type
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
                        WHEN NOT o.restricted_domestic AND o.category_l1 <> 'research_clinical' THEN 1
                        ELSE 2
                    END) ASC,
                    ts_rank_cd(o.search_tsv, to_tsquery('english', v_ts_or)) DESC,
                    o.opportunity_score DESC
            ) AS r_fts
        FROM public.opportunities o
        WHERE v_ts_or IS NOT NULL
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
                + (CASE WHEN v_intent_scholarship AND o.category_l1 IN ('scholarships', 'fellowships_exchanges') THEN 0.22 ELSE 0.0 END)
                + (CASE WHEN (COALESCE(query_text, '') ~* '\m(scholarship|scholarships|bursary)\M') AND NOT (COALESCE(query_text, '') ~* '\m(fellowship|exchange|erasmus)\M') AND o.category_l1 = 'scholarships' THEN 0.09 ELSE 0.0 END)
                + (CASE WHEN (v_intent_egypt OR only_egypt) AND LOWER(o.opportunity_name) ~ '\m(lebanon|jordan|tunisia|morocco|iraq|syria|palestine|yemen|sudan)\M' AND LOWER(o.opportunity_name) !~ '\m(egypt|egyptian)\M' THEN -0.18 ELSE 0.0 END)
                + (CASE WHEN v_intent_scholarship AND o.fee_usd = 0 AND (o.deadline_iso IS NULL OR o.deadline_iso >= CURRENT_DATE) THEN 0.05 ELSE 0.0 END)
                + (CASE WHEN v_intent_scholarship AND o.source_provider = 'elite_wikidata_seed' THEN 0.04 ELSE 0.0 END)
                + (CASE WHEN v_intent_scholarship AND o.category_l1 = 'research_clinical' THEN -0.45 ELSE 0.0 END)
                + (CASE WHEN v_intent_course AND o.category_l1 = 'courses_training' THEN 0.24 ELSE 0.0 END)
                + (CASE WHEN v_intent_course AND o.fee_usd = 0 AND o.category_l1 = 'courses_training' THEN 0.04 ELSE 0.0 END)
                + (CASE WHEN v_intent_course AND o.category_l1 = 'research_clinical' THEN -0.30 ELSE 0.0 END)
                + (CASE WHEN v_intent_volunteer AND o.category_l1 = 'volunteering_humanitarian' THEN 0.26 ELSE 0.0 END)
                + (CASE WHEN v_intent_volunteer AND o.category_l1 = 'research_clinical' THEN -0.30 ELSE 0.0 END)
                + (CASE WHEN v_intent_hackathon AND o.category_l1 = 'hackathons_competitions' THEN 0.26 ELSE 0.0 END)
                + (CASE WHEN v_intent_hackathon AND o.category_l1 = 'research_clinical' THEN -0.30 ELSE 0.0 END)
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
        s.opportunity_type
    FROM scored s
    ORDER BY s.rrf_score DESC, s.opportunity_score DESC
    LIMIT v_lim
    OFFSET v_off;
END;
$$;

-- Refresh Materialized Views & Populate v11 Instant Telemetry Snapshot
SELECT public.refresh_v10_materialized_views();
SELECT public.refresh_v11_evolution_snapshot();

GRANT EXECUTE ON FUNCTION public.hybrid_search_opportunities TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.get_v10_db_telemetry TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.get_v11_evolution_telemetry TO anon, authenticated;
