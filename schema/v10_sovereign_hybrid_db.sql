-- ============================================================================
-- Global Opportunities Wikipedia v10 — Sovereign Hybrid Database & Studio Schema
-- PostgreSQL 17 + pgvector 0.8+ (halfvec + HNSW) + pg_trgm + unaccent + RLS
-- ============================================================================

-- 1. Extensions
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS unaccent;

-- 2. Storage-Optimized Hot Canonical + halfvec(768) + Weighted TSVECTOR
ALTER TABLE public.opportunities
    ADD COLUMN IF NOT EXISTS content_hash TEXT,
    ADD COLUMN IF NOT EXISTS eligibility_json JSONB NOT NULL DEFAULT '{}'::JSONB,
    ADD COLUMN IF NOT EXISTS embedding_halfvec halfvec(768);

-- Backfill any existing vector(768) embeddings into compact halfvec(768)
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'opportunities' AND column_name = 'embedding'
    ) THEN
        UPDATE public.opportunities
        SET embedding_halfvec = embedding::halfvec(768)
        WHERE embedding IS NOT NULL AND embedding_halfvec IS NULL;
    END IF;
END $$;

-- Upgrade generated search_tsv to weighted A/B/C once if not yet upgraded
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_indexes WHERE schemaname = 'public' AND indexname = 'idx_opp_search_tsv_v10'
    ) THEN
        ALTER TABLE public.opportunities DROP COLUMN IF EXISTS search_tsv;
        ALTER TABLE public.opportunities
            ADD COLUMN search_tsv TSVECTOR GENERATED ALWAYS AS (
                setweight(to_tsvector('english', coalesce(opportunity_name, '')), 'A') ||
                setweight(to_tsvector('english', coalesce(country, '') || ' ' || coalesce(category_l1, '') || ' ' || coalesce(funder_domain, '')), 'B') ||
                setweight(to_tsvector('english', coalesce(funding, '') || ' ' || coalesce(track, '') || ' ' || coalesce(source_provider, '')), 'C')
            ) STORED;
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_opp_search_tsv_v10   ON public.opportunities USING GIN (search_tsv);
CREATE INDEX IF NOT EXISTS idx_opp_name_trgm_v10    ON public.opportunities USING GIN (opportunity_name gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_opp_halfvec_hnsw_v10 ON public.opportunities USING hnsw (embedding_halfvec halfvec_cosine_ops);

-- Also add halfvec(768) to program_entities
ALTER TABLE public.program_entities
    ADD COLUMN IF NOT EXISTS embedding_halfvec halfvec(768);

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'program_entities' AND column_name = 'embedding'
    ) THEN
        UPDATE public.program_entities
        SET embedding_halfvec = embedding::halfvec(768)
        WHERE embedding IS NOT NULL AND embedding_halfvec IS NULL;
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_entities_halfvec_hnsw_v10 ON public.program_entities USING hnsw (embedding_halfvec halfvec_cosine_ops);

-- Master Graph Edges Table (v8/v9/v10 fusion in Supabase)
CREATE TABLE IF NOT EXISTS public.master_graph_edges (
    edge_id         TEXT PRIMARY KEY,
    source_node     TEXT NOT NULL,
    edge_type       TEXT NOT NULL,
    target_node     TEXT NOT NULL,
    weight          NUMERIC(4, 2) NOT NULL DEFAULT 1.00,
    provenance_url  TEXT,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_mge_source ON public.master_graph_edges (source_node, edge_type);
CREATE INDEX IF NOT EXISTS idx_mge_target ON public.master_graph_edges (target_node);

-- 3. Temporal Versioning (SCD Type-2 Audit Trail)
CREATE TABLE IF NOT EXISTS public.opportunity_change_log (
    id               BIGSERIAL PRIMARY KEY,
    opportunity_key  TEXT NOT NULL,
    changed_fields   JSONB NOT NULL,
    old_values       JSONB NOT NULL,
    new_values       JSONB NOT NULL,
    detected_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_opp_changelog_key_time ON public.opportunity_change_log (opportunity_key, detected_at DESC);

CREATE OR REPLACE FUNCTION public.log_opportunity_changes()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    diff_fields JSONB := '[]'::JSONB;
    old_vals    JSONB := '{}'::JSONB;
    new_vals    JSONB := '{}'::JSONB;
BEGIN
    IF NEW.deadline IS DISTINCT FROM OLD.deadline THEN
        diff_fields := diff_fields || to_jsonb('deadline'::TEXT);
        old_vals := old_vals || jsonb_build_object('deadline', OLD.deadline);
        new_vals := new_vals || jsonb_build_object('deadline', NEW.deadline);
    END IF;
    IF NEW.funding IS DISTINCT FROM OLD.funding THEN
        diff_fields := diff_fields || to_jsonb('funding'::TEXT);
        old_vals := old_vals || jsonb_build_object('funding', OLD.funding);
        new_vals := new_vals || jsonb_build_object('funding', NEW.funding);
    END IF;
    IF NEW.funding_type IS DISTINCT FROM OLD.funding_type THEN
        diff_fields := diff_fields || to_jsonb('funding_type'::TEXT);
        old_vals := old_vals || jsonb_build_object('funding_type', OLD.funding_type);
        new_vals := new_vals || jsonb_build_object('funding_type', NEW.funding_type);
    END IF;
    IF NEW.fee_usd IS DISTINCT FROM OLD.fee_usd THEN
        diff_fields := diff_fields || to_jsonb('fee_usd'::TEXT);
        old_vals := old_vals || jsonb_build_object('fee_usd', OLD.fee_usd);
        new_vals := new_vals || jsonb_build_object('fee_usd', NEW.fee_usd);
    END IF;
    IF NEW.status IS DISTINCT FROM OLD.status THEN
        diff_fields := diff_fields || to_jsonb('status'::TEXT);
        old_vals := old_vals || jsonb_build_object('status', OLD.status);
        new_vals := new_vals || jsonb_build_object('status', NEW.status);
    END IF;
    IF NEW.official_url IS DISTINCT FROM OLD.official_url THEN
        diff_fields := diff_fields || to_jsonb('official_url'::TEXT);
        old_vals := old_vals || jsonb_build_object('official_url', OLD.official_url);
        new_vals := new_vals || jsonb_build_object('official_url', NEW.official_url);
    END IF;

    IF jsonb_array_length(diff_fields) > 0 THEN
        INSERT INTO public.opportunity_change_log (opportunity_key, changed_fields, old_values, new_values)
        VALUES (OLD.dedup_key, diff_fields, old_vals, new_vals);
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_opportunity_change_log ON public.opportunities;
CREATE TRIGGER trg_opportunity_change_log
    BEFORE UPDATE ON public.opportunities
    FOR EACH ROW
    EXECUTE FUNCTION public.log_opportunity_changes();

-- 4. Materialized Views for Sub-10ms Analytics
DROP MATERIALIZED VIEW IF EXISTS public.mv_category_stats;
CREATE MATERIALIZED VIEW public.mv_category_stats AS
SELECT
    category_l1,
    COUNT(*)::INTEGER AS total_count,
    COUNT(*) FILTER (WHERE LOWER(egypt_eligible) = 'yes')::INTEGER AS egypt_eligible_count,
    COUNT(*) FILTER (WHERE fee_usd = 0)::INTEGER AS zero_fee_count,
    COUNT(*) FILTER (WHERE zero_barrier_flag = TRUE)::INTEGER AS zero_barrier_count,
    ROUND(AVG(opportunity_score), 2) AS avg_score
FROM public.opportunities
WHERE status <> 'expired' AND category_l1 <> 'funder_graph'
GROUP BY category_l1
ORDER BY total_count DESC;
CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_cat_stats_pk ON public.mv_category_stats (category_l1);

DROP MATERIALIZED VIEW IF EXISTS public.mv_country_corridors;
CREATE MATERIALIZED VIEW public.mv_country_corridors AS
SELECT
    iso2::TEXT AS iso2,
    MAX(country) AS country,
    COUNT(*)::INTEGER AS total_count,
    COUNT(*) FILTER (WHERE LOWER(egypt_eligible) = 'yes')::INTEGER AS egypt_eligible_count,
    COUNT(*) FILTER (WHERE fee_usd = 0)::INTEGER AS zero_fee_count
FROM public.opportunities
WHERE status <> 'expired' AND category_l1 <> 'funder_graph'
GROUP BY iso2
ORDER BY total_count DESC;
CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_country_pk ON public.mv_country_corridors (iso2);

DROP MATERIALIZED VIEW IF EXISTS public.mv_egypt_zero_barrier;
CREATE MATERIALIZED VIEW public.mv_egypt_zero_barrier AS
SELECT
    dedup_key,
    id,
    opportunity_name,
    category_l1,
    track,
    country,
    iso2::TEXT AS iso2,
    funding_type,
    funding,
    fee_usd,
    ielts_req,
    delivery_mode,
    deadline,
    deadline_iso,
    status,
    official_url,
    source_provider,
    opportunity_score
FROM public.opportunities
WHERE status <> 'expired'
  AND category_l1 <> 'funder_graph'
  AND LOWER(egypt_eligible) = 'yes'
  AND fee_usd = 0
  AND (deadline_iso IS NULL OR deadline_iso >= CURRENT_DATE)
ORDER BY opportunity_score DESC, source_trust DESC;
CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_egypt_zb_pk ON public.mv_egypt_zero_barrier (dedup_key);

CREATE OR REPLACE FUNCTION public.refresh_v10_materialized_views()
RETURNS VOID
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = public
AS $$
BEGIN
    REFRESH MATERIALIZED VIEW public.mv_category_stats;
    REFRESH MATERIALIZED VIEW public.mv_country_corridors;
    REFRESH MATERIALIZED VIEW public.mv_egypt_zero_barrier;
END;
$$;

-- 5. Enterprise Hybrid Search RPC (Indexed FTS + pg_trgm + halfvec HNSW via RRF)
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
    total_matched BIGINT
)
LANGUAGE sql
STABLE
AS $$
WITH params AS (
    SELECT
        NULLIF(TRIM(COALESCE(query_text, '')), '') AS q,
        NULLIF(regexp_replace(TRIM(regexp_replace(COALESCE(query_text, ''), '[^a-zA-Z0-9\s]', ' ', 'g')), '\s+', ' | ', 'g'), '') AS ts_or_str,
        NULLIF(TRIM(COALESCE(filter_category, '')), '') AS cat,
        NULLIF(UPPER(TRIM(COALESCE(filter_country, ''))), '') AS cntry,
        GREATEST(1, LEAST(COALESCE(limit_count, 25), 200)) AS lim,
        GREATEST(0, COALESCE(offset_count, 0)) AS off
),
fts_hits AS (
    SELECT o.dedup_key, ROW_NUMBER() OVER (ORDER BY ts_rank_cd(o.search_tsv, to_tsquery('english', p.ts_or_str)) DESC, o.opportunity_score DESC) AS r_fts
    FROM public.opportunities o, params p
    WHERE p.ts_or_str IS NOT NULL
      AND o.status <> 'expired' AND o.category_l1 <> 'funder_graph'
      AND (o.deadline_iso IS NULL OR o.deadline_iso >= CURRENT_DATE)
      AND (p.cat IS NULL OR o.category_l1 = p.cat)
      AND (p.cntry IS NULL OR UPPER(o.iso2::TEXT) = p.cntry OR UPPER(o.country) LIKE '%' || p.cntry || '%')
      AND (NOT only_egypt OR LOWER(o.egypt_eligible) = 'yes')
      AND (max_fee_usd IS NULL OR o.fee_usd <= max_fee_usd)
      AND (NOT no_ielts_only OR LOWER(o.ielts_req) NOT LIKE 'yes%')
      AND o.search_tsv @@ to_tsquery('english', p.ts_or_str)
    LIMIT 250
),
trgm_hits AS (
    SELECT o.dedup_key, ROW_NUMBER() OVER (ORDER BY similarity(o.opportunity_name, p.q) DESC, o.opportunity_score DESC) AS r_trgm
    FROM public.opportunities o, params p
    WHERE p.q IS NOT NULL
      AND o.status <> 'expired' AND o.category_l1 <> 'funder_graph'
      AND (o.deadline_iso IS NULL OR o.deadline_iso >= CURRENT_DATE)
      AND (p.cat IS NULL OR o.category_l1 = p.cat)
      AND (p.cntry IS NULL OR UPPER(o.iso2::TEXT) = p.cntry OR UPPER(o.country) LIKE '%' || p.cntry || '%')
      AND (NOT only_egypt OR LOWER(o.egypt_eligible) = 'yes')
      AND (max_fee_usd IS NULL OR o.fee_usd <= max_fee_usd)
      AND (NOT no_ielts_only OR LOWER(o.ielts_req) NOT LIKE 'yes%')
      AND o.opportunity_name % p.q
    LIMIT 200
),
vec_hits AS (
    SELECT o.dedup_key, ROW_NUMBER() OVER (ORDER BY o.embedding_halfvec <=> query_embedding) AS r_vec
    FROM public.opportunities o, params p
    WHERE query_embedding IS NOT NULL
      AND o.embedding_halfvec IS NOT NULL
      AND o.status <> 'expired' AND o.category_l1 <> 'funder_graph'
      AND (o.deadline_iso IS NULL OR o.deadline_iso >= CURRENT_DATE)
      AND (p.cat IS NULL OR o.category_l1 = p.cat)
      AND (p.cntry IS NULL OR UPPER(o.iso2::TEXT) = p.cntry OR UPPER(o.country) LIKE '%' || p.cntry || '%')
      AND (NOT only_egypt OR LOWER(o.egypt_eligible) = 'yes')
      AND (max_fee_usd IS NULL OR o.fee_usd <= max_fee_usd)
      AND (NOT no_ielts_only OR LOWER(o.ielts_req) NOT LIKE 'yes%')
    ORDER BY o.embedding_halfvec <=> query_embedding
    LIMIT 200
),
browse_hits AS (
    SELECT o.dedup_key, ROW_NUMBER() OVER (ORDER BY o.opportunity_score DESC, o.source_trust DESC) AS r_browse
    FROM public.opportunities o, params p
    WHERE p.q IS NULL AND query_embedding IS NULL
      AND o.status <> 'expired' AND o.category_l1 <> 'funder_graph'
      AND (o.deadline_iso IS NULL OR o.deadline_iso >= CURRENT_DATE)
      AND (p.cat IS NULL OR o.category_l1 = p.cat)
      AND (p.cntry IS NULL OR UPPER(o.iso2::TEXT) = p.cntry OR UPPER(o.country) LIKE '%' || p.cntry || '%')
      AND (NOT only_egypt OR LOWER(o.egypt_eligible) = 'yes')
      AND (max_fee_usd IS NULL OR o.fee_usd <= max_fee_usd)
      AND (NOT no_ielts_only OR LOWER(o.ielts_req) NOT LIKE 'yes%')
    ORDER BY o.opportunity_score DESC, o.source_trust DESC
    LIMIT (SELECT lim + off + 50 FROM params)
),
candidates AS (
    SELECT dedup_key FROM fts_hits
    UNION
    SELECT dedup_key FROM trgm_hits
    UNION
    SELECT dedup_key FROM vec_hits
    UNION
    SELECT dedup_key FROM browse_hits
),
scored AS (
    SELECT
        o.*,
        (
            COALESCE(1.0 / (60.0 + fh.r_fts), 0.0)
            + COALESCE(0.8 / (60.0 + th.r_trgm), 0.0)
            + COALESCE(1.2 / (60.0 + vh.r_vec), 0.0)
            + COALESCE(1.0 / (60.0 + bh.r_browse), 0.0)
            + (COALESCE(o.opportunity_score, 50)::DOUBLE PRECISION / 500.0)
        ) AS rrf_score,
        COUNT(*) OVER () AS total_cnt
    FROM candidates c
    JOIN public.opportunities o ON o.dedup_key = c.dedup_key
    LEFT JOIN fts_hits fh ON fh.dedup_key = c.dedup_key
    LEFT JOIN trgm_hits th ON th.dedup_key = c.dedup_key
    LEFT JOIN vec_hits vh ON vh.dedup_key = c.dedup_key
    LEFT JOIN browse_hits bh ON bh.dedup_key = c.dedup_key
)
SELECT
    s.dedup_key,
    s.id,
    s.opportunity_name,
    s.category_l1,
    s.track,
    s.country,
    s.iso2::TEXT AS iso2,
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
    s.total_cnt AS total_matched
FROM scored s
ORDER BY s.rrf_score DESC, s.opportunity_score DESC
LIMIT (SELECT lim FROM params)
OFFSET (SELECT off FROM params);
$$;

-- Safe Read-Only Telemetry RPC for Live Data Studio
CREATE OR REPLACE FUNCTION public.get_v10_db_telemetry()
RETURNS JSONB
LANGUAGE sql
SECURITY DEFINER
SET search_path = public
AS $$
SELECT jsonb_build_object(
    'db_size_bytes', pg_database_size(current_database()),
    'db_size_pretty', pg_size_pretty(pg_database_size(current_database())),
    'opportunities_count', (SELECT COUNT(*) FROM public.opportunities),
    'live_open_count', (SELECT COUNT(*) FROM public.opportunities WHERE status <> 'expired' AND category_l1 <> 'funder_graph'),
    'organizations_count', (SELECT COUNT(*) FROM public.organizations),
    'program_entities_count', (SELECT COUNT(*) FROM public.program_entities),
    'eligibility_rules_count', (SELECT COUNT(*) FROM public.eligibility_rules),
    'master_graph_edges_count', (SELECT COUNT(*) FROM public.master_graph_edges),
    'opportunities_halfvec_count', (SELECT COUNT(*) FROM public.opportunities WHERE embedding_halfvec IS NOT NULL),
    'entities_halfvec_count', (SELECT COUNT(*) FROM public.program_entities WHERE embedding_halfvec IS NOT NULL),
    'change_log_count', (SELECT COUNT(*) FROM public.opportunity_change_log)
);
$$;

-- 6. Public Read-Only RLS Policies (strict SELECT-only for anon & authenticated)
DO $$
DECLARE
    tbl TEXT;
BEGIN
    FOREACH tbl IN ARRAY ARRAY[
        'opportunities',
        'organizations',
        'program_entities',
        'program_cycles',
        'eligibility_rules',
        'master_graph_edges',
        'opportunity_change_log',
        'funders'
    ]
    LOOP
        EXECUTE format('ALTER TABLE public.%I ENABLE ROW LEVEL SECURITY;', tbl);
        EXECUTE format('GRANT SELECT ON public.%I TO anon, authenticated;', tbl);
        EXECUTE format('DROP POLICY IF EXISTS public_read_only_%I ON public.%I;', tbl, tbl);
        EXECUTE format('CREATE POLICY public_read_only_%I ON public.%I FOR SELECT TO anon, authenticated USING (true);', tbl, tbl);
    END LOOP;
END $$;

GRANT SELECT ON public.mv_category_stats, public.mv_country_corridors, public.mv_egypt_zero_barrier TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.hybrid_search_opportunities TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.get_v10_db_telemetry TO anon, authenticated;
