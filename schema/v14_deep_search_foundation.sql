-- ============================================================================
-- SS Global Opportunities Wikipedia v14 — Deep Search & Formal Knowledge Foundation
-- PostgreSQL 17 + pgvector 0.8.2 (Matryoshka halfvec(384) + bit(384) Binary
-- Quantization + Iterative HNSW + Clause-Level PDF RAG + Formal Eligibility
-- Proof Solver + 2-Hop GraphRAG + Deep Research Dossier RPC) — $0/month Safe
-- ============================================================================

CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS unaccent;

-- 1. Drop redundant legacy v6 vector(768) index to reclaim space before 384-dim upgrade
DROP INDEX IF EXISTS public.idx_opp_embedding_hnsw;

-- 2. Add Matryoshka halfvec(384) columns on opportunities & program_entities
ALTER TABLE public.opportunities
    ADD COLUMN IF NOT EXISTS embedding_384 halfvec(384);

ALTER TABLE public.program_entities
    ADD COLUMN IF NOT EXISTS embedding_384 halfvec(384);

CREATE INDEX IF NOT EXISTS idx_opp_halfvec384_hnsw_v14
    ON public.opportunities USING hnsw (embedding_384 halfvec_cosine_ops)
    WHERE embedding_384 IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_opp_bin384_hnsw_v14
    ON public.opportunities USING hnsw ((binary_quantize(embedding_384)::bit(384)) bit_hamming_ops)
    WHERE embedding_384 IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_entities_halfvec384_hnsw_v14
    ON public.program_entities USING hnsw (embedding_384 halfvec_cosine_ops)
    WHERE embedding_384 IS NOT NULL;

-- 3. Clause-Level Official Policy & PDF RAG Store
CREATE TABLE IF NOT EXISTS public.policy_evidence_chunks (
    chunk_id       TEXT PRIMARY KEY,
    entity_id      TEXT,
    dedup_key      TEXT,
    slug           TEXT,
    source_url     TEXT NOT NULL,
    doc_type       TEXT NOT NULL DEFAULT 'html', -- html | pdf | sublink
    chunk_index    INT NOT NULL DEFAULT 0,
    section_label  TEXT NOT NULL DEFAULT 'general',
    chunk_text     TEXT NOT NULL,
    search_tsv     TSVECTOR GENERATED ALWAYS AS (
        to_tsvector('english', coalesce(section_label, '') || ' ' || coalesce(chunk_text, ''))
    ) STORED,
    embedding_384  halfvec(384),
    content_sha256 CHAR(64),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pec_entity_v14   ON public.policy_evidence_chunks (entity_id);
CREATE INDEX IF NOT EXISTS idx_pec_dedup_v14    ON public.policy_evidence_chunks (dedup_key);
CREATE INDEX IF NOT EXISTS idx_pec_slug_v14     ON public.policy_evidence_chunks (slug);
CREATE INDEX IF NOT EXISTS idx_pec_tsv_gin_v14  ON public.policy_evidence_chunks USING GIN (search_tsv);
CREATE INDEX IF NOT EXISTS idx_pec_vec384_v14   ON public.policy_evidence_chunks USING hnsw (embedding_384 halfvec_cosine_ops)
    WHERE embedding_384 IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_opp_funder_domain_v14 ON public.opportunities (funder_domain);
CREATE INDEX IF NOT EXISTS idx_opp_id_v14 ON public.opportunities (id);
CREATE INDEX IF NOT EXISTS idx_org_search_tsv_v14 ON public.organizations
    USING gin (to_tsvector('english', coalesce(canonical_name, '') || ' ' || coalesce(org_type, '')));
CREATE INDEX IF NOT EXISTS idx_ent_lower_name_v14 ON public.program_entities (LOWER(canonical_name));
CREATE INDEX IF NOT EXISTS idx_pc_entity_updated_v14 ON public.program_cycles (entity_id, updated_at DESC);

ALTER TABLE public.policy_evidence_chunks ENABLE ROW LEVEL SECURITY;
GRANT SELECT ON public.policy_evidence_chunks TO anon, authenticated;
DROP POLICY IF EXISTS public_read_only_policy_chunks ON public.policy_evidence_chunks;
CREATE POLICY public_read_only_policy_chunks
    ON public.policy_evidence_chunks FOR SELECT TO anon, authenticated USING (true);

-- 4. Public Read-Only RLS for Community Outcomes & Verification Signals + Aggregated View
ALTER TABLE public.community_outcomes ENABLE ROW LEVEL SECURITY;
GRANT SELECT ON public.community_outcomes TO anon, authenticated;
DROP POLICY IF EXISTS public_read_only_community_outcomes ON public.community_outcomes;
CREATE POLICY public_read_only_community_outcomes
    ON public.community_outcomes FOR SELECT TO anon, authenticated USING (true);

ALTER TABLE public.verification_signals ENABLE ROW LEVEL SECURITY;
GRANT SELECT ON public.verification_signals TO anon, authenticated;
DROP POLICY IF EXISTS public_read_only_verification_signals ON public.verification_signals;
CREATE POLICY public_read_only_verification_signals
    ON public.verification_signals FOR SELECT TO anon, authenticated USING (true);

CREATE MATERIALIZED VIEW IF NOT EXISTS public.mv_community_outcome_stats AS
SELECT
    pe.entity_id,
    COUNT(DISTINCT co.outcome_id)::INT AS outcome_reports_count,
    COUNT(DISTINCT co.outcome_id) FILTER (WHERE co.outcome_status = 'awarded')::INT AS awarded_reports_count,
    COUNT(DISTINCT vs.signal_id) FILTER (WHERE vs.signal_type = 'verified_legit')::INT AS verified_legit_votes,
    COUNT(DISTINCT vs.signal_id) FILTER (WHERE vs.signal_type = 'scam_report')::INT AS scam_report_votes,
    COUNT(DISTINCT vs.signal_id) FILTER (WHERE vs.signal_type = 'link_dead')::INT AS link_dead_votes
FROM public.program_entities pe
LEFT JOIN public.community_outcomes co ON co.entity_id = pe.entity_id
LEFT JOIN public.verification_signals vs ON vs.entity_id = pe.entity_id
GROUP BY pe.entity_id;

CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_comm_outcome_entity ON public.mv_community_outcome_stats (entity_id);
GRANT SELECT ON public.mv_community_outcome_stats TO anon, authenticated;

-- 5. Formal Deterministic Eligibility Proof Solver
CREATE OR REPLACE FUNCTION public.evaluate_eligibility_proof(
    p_dedup_key TEXT,
    p_nationality TEXT DEFAULT 'EG',
    p_age INT DEFAULT NULL,
    p_degree TEXT DEFAULT NULL,
    p_gpa_pct NUMERIC DEFAULT NULL,
    p_ielts NUMERIC DEFAULT NULL,
    p_max_fee NUMERIC DEFAULT NULL
)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
SECURITY DEFINER
SET search_path = public
AS $$
DECLARE
    v_opp public.opportunities%ROWTYPE;
    v_ent public.program_entities%ROWTYPE;
    v_rule public.eligibility_rules%ROWTYPE;
    v_nat TEXT := UPPER(COALESCE(NULLIF(TRIM(p_nationality), ''), 'EG'));
    v_deg TEXT := LOWER(TRIM(COALESCE(p_degree, '')));
    v_reasons TEXT[] := ARRAY[]::TEXT[];
    v_blockers TEXT[] := ARRAY[]::TEXT[];
    v_verdict TEXT := 'UNVERIFIED';
    v_has_rule BOOLEAN := FALSE;
    v_has_opp BOOLEAN := FALSE;
BEGIN
    SELECT * INTO v_opp FROM public.opportunities WHERE dedup_key = p_dedup_key LIMIT 1;
    v_has_opp := FOUND;

    IF v_has_opp THEN
        SELECT pe.* INTO v_ent
        FROM public.program_entities pe
        WHERE pe.entity_id = v_opp.id
           OR LOWER(pe.canonical_name) = LOWER(v_opp.opportunity_name)
        LIMIT 1;
    ELSE
        SELECT pe.* INTO v_ent
        FROM public.program_entities pe
        WHERE pe.entity_id = p_dedup_key OR pe.slug = p_dedup_key
        LIMIT 1;
    END IF;

    IF v_ent.entity_id IS NOT NULL THEN
        SELECT er.* INTO v_rule
        FROM public.program_cycles pc
        JOIN public.eligibility_rules er ON er.cycle_id = pc.cycle_id
        WHERE pc.entity_id = v_ent.entity_id
        ORDER BY pc.updated_at DESC
        LIMIT 1;
        v_has_rule := FOUND;
    END IF;

    IF NOT v_has_opp AND v_ent.entity_id IS NULL THEN
        RETURN jsonb_build_object(
            'verdict', 'UNVERIFIED',
            'reasons', ARRAY['record_not_found']::TEXT[],
            'blockers', ARRAY[]::TEXT[]
        );
    END IF;

    -- Nationality check
    IF v_has_opp AND COALESCE(v_opp.restricted_domestic, FALSE) AND v_nat <> UPPER(COALESCE(v_opp.iso2::TEXT, '')) THEN
        v_blockers := array_append(v_blockers, 'Restricted domestic opportunity (' || COALESCE(v_opp.iso2::TEXT, 'DOMESTIC') || ')');
    ELSIF v_has_rule AND v_nat = ANY(v_rule.eligible_iso2_deny) THEN
        v_blockers := array_append(v_blockers, 'Nationality ' || v_nat || ' explicitly excluded by official rule');
    ELSIF v_has_rule AND ('ALL' = ANY(v_rule.eligible_iso2_allow) OR v_nat = ANY(v_rule.eligible_iso2_allow)) THEN
        v_reasons := array_append(v_reasons, 'Nationality ' || v_nat || ' allowed in extracted eligibility rule');
    ELSIF v_has_opp AND v_nat = 'EG' AND LOWER(COALESCE(v_opp.egypt_eligible, '')) = 'yes' THEN
        v_reasons := array_append(v_reasons, 'Verified Egypt-eligible');
    ELSIF v_has_opp AND v_nat = 'EG' AND LOWER(COALESCE(v_opp.egypt_eligible, '')) = 'no' THEN
        v_blockers := array_append(v_blockers, 'Not eligible for Egyptian applicants');
    END IF;

    -- Age check
    IF p_age IS NOT NULL AND v_has_rule THEN
        IF v_rule.max_age IS NOT NULL AND p_age > v_rule.max_age THEN
            v_blockers := array_append(v_blockers, 'Applicant age ' || p_age || ' exceeds max_age ' || v_rule.max_age);
        ELSIF v_rule.min_age IS NOT NULL AND p_age < v_rule.min_age THEN
            v_blockers := array_append(v_blockers, 'Applicant age ' || p_age || ' below min_age ' || v_rule.min_age);
        ELSIF v_rule.max_age IS NOT NULL OR v_rule.min_age IS NOT NULL THEN
            v_reasons := array_append(v_reasons, 'Age ' || p_age || ' within allowed bounds');
        END IF;
    END IF;

    -- Degree check
    IF v_deg <> '' AND v_has_rule AND array_length(v_rule.allowed_current_degrees, 1) > 0 THEN
        IF 'open_any' = ANY(v_rule.allowed_current_degrees) OR v_deg = ANY(v_rule.allowed_current_degrees) THEN
            v_reasons := array_append(v_reasons, 'Degree level (' || v_deg || ') accepted');
        ELSE
            v_reasons := array_append(v_reasons, 'Requires degree review: ' || array_to_string(v_rule.allowed_current_degrees, ', '));
        END IF;
    END IF;

    -- GPA check
    IF p_gpa_pct IS NOT NULL AND v_has_rule AND v_rule.min_gpa_percent IS NOT NULL THEN
        IF p_gpa_pct < v_rule.min_gpa_percent THEN
            v_blockers := array_append(v_blockers, 'GPA ' || p_gpa_pct || '% below minimum ' || v_rule.min_gpa_percent || '%');
        ELSE
            v_reasons := array_append(v_reasons, 'GPA ' || p_gpa_pct || '% meets minimum ' || v_rule.min_gpa_percent || '%');
        END IF;
    END IF;

    -- English / IELTS check
    IF v_has_rule THEN
        IF v_rule.english_test_policy IN ('not_required', 'moi_accepted', 'waived_at_application') THEN
            v_reasons := array_append(v_reasons, 'English policy: ' || v_rule.english_test_policy);
        ELSIF p_ielts IS NOT NULL AND v_rule.min_ielts_score IS NOT NULL THEN
            IF p_ielts < v_rule.min_ielts_score THEN
                v_blockers := array_append(v_blockers, 'IELTS ' || p_ielts || ' below minimum ' || v_rule.min_ielts_score);
            ELSE
                v_reasons := array_append(v_reasons, 'IELTS ' || p_ielts || ' meets minimum ' || v_rule.min_ielts_score);
            END IF;
        END IF;
    ELSIF v_has_opp AND LOWER(COALESCE(v_opp.ielts_req, '')) NOT LIKE 'yes%' THEN
        v_reasons := array_append(v_reasons, 'No mandatory IELTS recorded');
    END IF;

    -- Fee check
    IF p_max_fee IS NOT NULL AND v_has_opp THEN
        IF COALESCE(v_opp.fee_usd, 0) > p_max_fee THEN
            v_blockers := array_append(v_blockers, 'Application fee $' || v_opp.fee_usd || ' exceeds max $' || p_max_fee);
        ELSIF COALESCE(v_opp.fee_usd, 0) = 0 THEN
            v_reasons := array_append(v_reasons, '$0 application fee');
        END IF;
    END IF;

    IF array_length(v_blockers, 1) > 0 THEN
        v_verdict := 'INELIGIBLE';
    ELSIF v_has_rule AND array_length(v_reasons, 1) >= 2 THEN
        v_verdict := 'ELIGIBLE';
    ELSIF array_length(v_reasons, 1) >= 1 THEN
        v_verdict := 'CONDITIONAL';
    ELSE
        v_verdict := 'UNVERIFIED';
    END IF;

    RETURN jsonb_build_object(
        'verdict', v_verdict,
        'has_deep_rule', v_has_rule,
        'confidence', CASE WHEN v_has_rule THEN COALESCE(v_rule.extraction_confidence, 0.80) ELSE 0.55 END,
        'reasons', COALESCE(v_reasons, ARRAY[]::TEXT[]),
        'blockers', COALESCE(v_blockers, ARRAY[]::TEXT[]),
        'english_policy', CASE WHEN v_has_rule THEN v_rule.english_test_policy ELSE COALESCE(v_opp.ielts_req, 'varies') END,
        'required_documents', CASE WHEN v_has_rule THEN COALESCE(v_rule.required_documents, ARRAY[]::TEXT[]) ELSE ARRAY[]::TEXT[] END,
        'financial_breakdown', CASE
            WHEN v_has_rule THEN jsonb_build_object(
                'tuition_pct', v_rule.tuition_pct,
                'monthly_stipend_usd', v_rule.monthly_stipend_usd,
                'flights_covered', v_rule.flights_covered,
                'housing_covered', v_rule.housing_covered,
                'visa_covered', v_rule.visa_covered,
                'health_insurance_covered', v_rule.health_insurance_covered
            )
            ELSE '{}'::JSONB
        END,
        'evidence_quotes', CASE WHEN v_has_rule THEN COALESCE(v_rule.evidence_quotes, '[]'::JSONB) ELSE '[]'::JSONB END
    );
END;
$$;

-- 6. SS Deep Search v14 RPC (Matryoshka 384 + Binary Quantization + Clause RAG + 2-Hop GraphRAG + Proof)
DROP FUNCTION IF EXISTS public.ss_deep_search_v14(TEXT, halfvec, TEXT, TEXT, BOOLEAN, NUMERIC, BOOLEAN, TEXT, INT, TEXT, NUMERIC, INT, INT);

CREATE OR REPLACE FUNCTION public.ss_deep_search_v14(
    query_text TEXT DEFAULT '',
    query_embedding_384 halfvec(384) DEFAULT NULL,
    filter_category TEXT DEFAULT NULL,
    filter_country TEXT DEFAULT NULL,
    only_egypt BOOLEAN DEFAULT FALSE,
    max_fee_usd NUMERIC DEFAULT NULL,
    no_ielts_only BOOLEAN DEFAULT FALSE,
    profile_nationality TEXT DEFAULT 'EG',
    profile_age INT DEFAULT NULL,
    profile_degree TEXT DEFAULT NULL,
    profile_gpa NUMERIC DEFAULT NULL,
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
    cycle_stability_score SMALLINT,
    org_canonical_name TEXT,
    evidence_snippet TEXT,
    eligibility_verdict TEXT,
    eligibility_proof JSONB
)
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = public
SET statement_timeout = '12s'
AS $$
#variable_conflict use_column
DECLARE
    v_q TEXT := NULLIF(TRIM(COALESCE(query_text, '')), '');
    v_ts_or TEXT := NULLIF(regexp_replace(TRIM(regexp_replace(COALESCE(query_text, ''), '[^a-zA-Z0-9\s]', ' ', 'g')), '\s+', ' | ', 'g'), '');
    v_cat TEXT := NULLIF(TRIM(COALESCE(filter_category, '')), '');
    v_cntry TEXT := NULLIF(UPPER(TRIM(COALESCE(filter_country, ''))), '');
    v_lim INT := GREATEST(1, LEAST(COALESCE(limit_count, 25), 100));
    v_off INT := GREATEST(0, COALESCE(offset_count, 0));
    v_q_bin bit(384) := CASE WHEN query_embedding_384 IS NOT NULL THEN binary_quantize(query_embedding_384)::bit(384) ELSE NULL END;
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
    -- Enable pgvector 0.8.2 iterative HNSW scan so filtered queries never drop candidates
    SET LOCAL hnsw.iterative_scan = 'relaxed_order';

    IF v_q IS NULL AND query_embedding_384 IS NULL THEN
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
                        SELECT COUNT(*)::BIGINT FROM (
                            SELECT 1 FROM public.opportunities o2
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
            ORDER BY o.restricted_domestic ASC, o.trust_rank DESC, o.opportunity_score DESC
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
            b.predicted_next_open_month, b.cycle_stability_score,
            COALESCE((SELECT org.canonical_name FROM public.organizations org WHERE org.domain = b.funder_domain LIMIT 1), b.funder_domain) AS org_canonical_name,
            (SELECT LEFT(pec.chunk_text, 240) FROM public.policy_evidence_chunks pec WHERE pec.dedup_key = b.dedup_key ORDER BY pec.chunk_index ASC LIMIT 1) AS evidence_snippet,
            COALESCE(proof.val->>'verdict', 'UNVERIFIED') AS eligibility_verdict,
            proof.val AS eligibility_proof
        FROM browse_hits b
        CROSS JOIN LATERAL (SELECT public.evaluate_eligibility_proof(b.dedup_key, profile_nationality, profile_age, profile_degree, profile_gpa, NULL, max_fee_usd) AS val) proof;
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
          AND (SELECT COUNT(*) FROM fts_exact_hits) < 8
          AND o.status <> 'expired' AND o.category_l1 <> 'funder_graph'
          AND (o.deadline_iso IS NULL OR o.deadline_iso >= CURRENT_DATE)
          AND (v_cat IS NULL OR o.category_l1 = v_cat)
          AND (v_cntry IS NULL OR UPPER(o.iso2::TEXT) = v_cntry OR UPPER(o.country) LIKE '%' || v_cntry || '%')
          AND (NOT only_egypt OR LOWER(o.egypt_eligible) = 'yes')
          AND (max_fee_usd IS NULL OR o.fee_usd <= max_fee_usd)
          AND (NOT no_ielts_only OR LOWER(o.ielts_req) NOT LIKE 'yes%')
          AND o.search_tsv @@ to_tsquery('english', v_ts_or)
        LIMIT 200
    ),
    bin_coarse AS (
        SELECT o.dedup_key
        FROM public.opportunities o
        WHERE v_q_bin IS NOT NULL
          AND o.embedding_384 IS NOT NULL
          AND o.status <> 'expired' AND o.category_l1 <> 'funder_graph'
          AND (o.deadline_iso IS NULL OR o.deadline_iso >= CURRENT_DATE)
          AND (v_cat IS NULL OR o.category_l1 = v_cat)
          AND (v_cntry IS NULL OR UPPER(o.iso2::TEXT) = v_cntry OR UPPER(o.country) LIKE '%' || v_cntry || '%')
          AND (NOT only_egypt OR LOWER(o.egypt_eligible) = 'yes')
          AND (max_fee_usd IS NULL OR o.fee_usd <= max_fee_usd)
          AND (NOT no_ielts_only OR LOWER(o.ielts_req) NOT LIKE 'yes%')
        ORDER BY (binary_quantize(o.embedding_384)::bit(384)) <~> v_q_bin
        LIMIT 300
    ),
    vec384_hits AS (
        SELECT
            o.dedup_key,
            ROW_NUMBER() OVER (ORDER BY o.embedding_384 <=> query_embedding_384) AS r_vec
        FROM public.opportunities o
        WHERE query_embedding_384 IS NOT NULL
          AND o.embedding_384 IS NOT NULL
          AND o.status <> 'expired' AND o.category_l1 <> 'funder_graph'
          AND (o.deadline_iso IS NULL OR o.deadline_iso >= CURRENT_DATE)
          AND (v_cat IS NULL OR o.category_l1 = v_cat)
          AND (v_cntry IS NULL OR UPPER(o.iso2::TEXT) = v_cntry OR UPPER(o.country) LIKE '%' || v_cntry || '%')
          AND (NOT only_egypt OR LOWER(o.egypt_eligible) = 'yes')
          AND (max_fee_usd IS NULL OR o.fee_usd <= max_fee_usd)
          AND (NOT no_ielts_only OR LOWER(o.ielts_req) NOT LIKE 'yes%')
        ORDER BY o.embedding_384 <=> query_embedding_384
        LIMIT 180
    ),
    clause_hits AS (
        SELECT
            pec.dedup_key,
            LEFT(pec.chunk_text, 240) AS snippet,
            ROW_NUMBER() OVER (
                ORDER BY
                    CASE WHEN query_embedding_384 IS NOT NULL AND pec.embedding_384 IS NOT NULL
                         THEN (1.0 - (pec.embedding_384 <=> query_embedding_384))
                         ELSE ts_rank_cd(pec.search_tsv, COALESCE(websearch_to_tsquery('english', v_q), to_tsquery('english', v_ts_or)))
                    END DESC
            ) AS r_clause
        FROM public.policy_evidence_chunks pec
        JOIN public.opportunities o ON o.dedup_key = pec.dedup_key
        WHERE pec.dedup_key IS NOT NULL
          AND o.status <> 'expired' AND o.category_l1 <> 'funder_graph'
          AND (o.deadline_iso IS NULL OR o.deadline_iso >= CURRENT_DATE)
          AND (v_cat IS NULL OR o.category_l1 = v_cat)
          AND (v_cntry IS NULL OR UPPER(o.iso2::TEXT) = v_cntry OR UPPER(o.country) LIKE '%' || v_cntry || '%')
          AND (NOT only_egypt OR LOWER(o.egypt_eligible) = 'yes')
          AND (max_fee_usd IS NULL OR o.fee_usd <= max_fee_usd)
          AND (NOT no_ielts_only OR LOWER(o.ielts_req) NOT LIKE 'yes%')
          AND (
              (query_embedding_384 IS NOT NULL AND pec.embedding_384 IS NOT NULL)
              OR (v_ts_or IS NOT NULL AND pec.search_tsv @@ to_tsquery('english', v_ts_or))
          )
        LIMIT 80
    ),
    clause_best AS (
        SELECT DISTINCT ON (ch.dedup_key) ch.dedup_key, ch.r_clause, ch.snippet
        FROM clause_hits ch
        WHERE ch.dedup_key IS NOT NULL
        ORDER BY ch.dedup_key, ch.r_clause ASC
    ),
    matched_orgs AS MATERIALIZED (
        SELECT org.domain, org.canonical_name, org.trust_score
        FROM public.organizations org
        WHERE v_ts_or IS NOT NULL
          AND to_tsvector('english', coalesce(org.canonical_name, '') || ' ' || coalesce(org.org_type, '')) @@ to_tsquery('english', v_ts_or)
        LIMIT 30
    ),
    graph_hits AS (
        -- 2-hop GraphRAG: Matched Organizations joined via indexed funder_domain
        SELECT DISTINCT ON (o.dedup_key)
            o.dedup_key,
            COALESCE(mo.canonical_name, o.funder_domain) AS org_name,
            ROW_NUMBER() OVER (ORDER BY COALESCE(mo.trust_score, o.trust_rank, 80) DESC, o.opportunity_score DESC) AS r_graph
        FROM matched_orgs mo
        JOIN public.opportunities o ON o.funder_domain = mo.domain
        WHERE o.status <> 'expired' AND o.category_l1 <> 'funder_graph'
          AND (o.deadline_iso IS NULL OR o.deadline_iso >= CURRENT_DATE)
          AND (v_cat IS NULL OR o.category_l1 = v_cat)
          AND (v_cntry IS NULL OR UPPER(o.iso2::TEXT) = v_cntry OR UPPER(o.country) LIKE '%' || v_cntry || '%')
          AND (NOT only_egypt OR LOWER(o.egypt_eligible) = 'yes')
          AND (max_fee_usd IS NULL OR o.fee_usd <= max_fee_usd)
          AND (NOT no_ielts_only OR LOWER(o.ielts_req) NOT LIKE 'yes%')
        LIMIT 60
    ),
    candidates AS (
        SELECT fe.dedup_key FROM fts_exact_hits fe
        UNION
        SELECT fo.dedup_key FROM fts_or_hits fo
        UNION
        SELECT bc.dedup_key FROM bin_coarse bc
        UNION
        SELECT vh.dedup_key FROM vec384_hits vh
        UNION
        SELECT cb.dedup_key FROM clause_best cb
        UNION
        SELECT gh.dedup_key FROM graph_hits gh
    ),
    scored AS (
        SELECT
            o.*,
            gh.org_name AS graph_org_name,
            cb.snippet AS clause_snippet,
            (
                COALESCE(2.2 / (60.0 + eh.r_exact), 0.0)
                + COALESCE(1.0 / (60.0 + fh.r_fts), 0.0)
                + COALESCE(2.0 / (60.0 + vh.r_vec), 0.0)
                + COALESCE(1.2 / (60.0 + cb.r_clause), 0.0)
                + COALESCE(0.9 / (60.0 + gh.r_graph), 0.0)
                + (COALESCE(o.opportunity_score, 50)::DOUBLE PRECISION / 10000.0)
                + (CASE WHEN o.provenance_tier = 'TIER_1_OFFICIAL' THEN 0.035 * (COALESCE(o.trust_rank, 80)::DOUBLE PRECISION / 100.0) ELSE 0.0 END)
                + (CASE WHEN array_length(o.scam_risk_flags, 1) > 0 THEN -0.25 ELSE 0.0 END)
                + (CASE WHEN v_intent_scholarship AND o.category_l1 IN ('scholarships', 'fellowships_exchanges') THEN 0.22 ELSE 0.0 END)
                + (CASE WHEN (COALESCE(query_text, '') ~* '\m(scholarship|scholarships|bursary)\M') AND NOT (COALESCE(query_text, '') ~* '\m(fellowship|exchange|erasmus)\M') AND o.category_l1 = 'scholarships' THEN 0.09 ELSE 0.0 END)
                + (CASE WHEN (v_intent_egypt OR only_egypt) AND LOWER(o.opportunity_name) ~ '\m(lebanon|jordan|tunisia|morocco|iraq|syria|palestine|yemen|sudan)\M' AND LOWER(o.opportunity_name) !~ '\m(egypt|egyptian)\M' THEN -0.18 ELSE 0.0 END)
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
                + (CASE WHEN EXISTS (
                    SELECT 1
                    FROM public.program_entities pe
                    JOIN public.program_cycles pc ON pc.entity_id = pe.entity_id
                    JOIN public.eligibility_rules er ON er.cycle_id = pc.cycle_id
                    WHERE (pe.entity_id = o.id OR LOWER(pe.canonical_name) = LOWER(o.opportunity_name))
                      AND UPPER(COALESCE(NULLIF(TRIM(profile_nationality), ''), 'EG')) = ANY(er.eligible_iso2_deny)
                ) THEN -0.65 ELSE 0.0 END)
            ) AS rrf_score,
            COUNT(*) OVER () AS total_cnt
        FROM candidates c
        JOIN public.opportunities o ON o.dedup_key = c.dedup_key
        LEFT JOIN fts_exact_hits eh ON eh.dedup_key = c.dedup_key
        LEFT JOIN fts_or_hits fh ON fh.dedup_key = c.dedup_key
        LEFT JOIN vec384_hits vh ON vh.dedup_key = c.dedup_key
        LEFT JOIN clause_best cb ON cb.dedup_key = c.dedup_key
        LEFT JOIN graph_hits gh ON gh.dedup_key = c.dedup_key
    ),
    top_pool AS (
        SELECT * FROM scored
        ORDER BY rrf_score DESC, opportunity_score DESC
        LIMIT GREATEST(v_lim + v_off + 20, 40)
    ),
    proved AS (
        SELECT
            tp.*,
            proof.val AS proof_val,
            COALESCE(proof.val->>'verdict', 'UNVERIFIED') AS proof_verdict
        FROM top_pool tp
        CROSS JOIN LATERAL (SELECT public.evaluate_eligibility_proof(tp.dedup_key, profile_nationality, profile_age, profile_degree, profile_gpa, NULL, max_fee_usd) AS val) proof
    ),
    paged AS (
        SELECT * FROM proved
        ORDER BY
            (CASE proof_verdict WHEN 'ELIGIBLE' THEN 0 WHEN 'CONDITIONAL' THEN 1 WHEN 'UNVERIFIED' THEN 2 ELSE 3 END) ASC,
            rrf_score DESC,
            opportunity_score DESC
        LIMIT v_lim OFFSET v_off
    )
    SELECT
        p.dedup_key, p.id, p.opportunity_name, p.category_l1, p.track,
        p.country, p.iso2::TEXT, p.funding_type, p.funding, p.fee_usd,
        p.ielts_req, p.egypt_eligible, p.zero_barrier_flag, p.delivery_mode,
        p.deadline, p.deadline_iso, p.status, p.official_url, p.funder_domain,
        p.source_provider, p.source_trust, p.opportunity_score,
        p.rrf_score,
        p.total_cnt AS total_matched,
        p.restricted_domestic, p.opportunity_type,
        p.provenance_tier, p.trust_rank, p.scam_risk_flags,
        p.predicted_next_open_month, p.cycle_stability_score,
        COALESCE(p.graph_org_name, (SELECT org.canonical_name FROM public.organizations org WHERE org.domain = p.funder_domain LIMIT 1), p.funder_domain) AS org_canonical_name,
        COALESCE(p.clause_snippet, (SELECT LEFT(pec.chunk_text, 240) FROM public.policy_evidence_chunks pec WHERE pec.dedup_key = p.dedup_key ORDER BY pec.chunk_index ASC LIMIT 1)) AS evidence_snippet,
        p.proof_verdict AS eligibility_verdict,
        p.proof_val AS eligibility_proof
    FROM paged p
    ORDER BY
        (CASE p.proof_verdict WHEN 'ELIGIBLE' THEN 0 WHEN 'CONDITIONAL' THEN 1 WHEN 'UNVERIFIED' THEN 2 ELSE 3 END) ASC,
        p.rrf_score DESC,
        p.opportunity_score DESC;
END;
$$;

-- 7. Full Deep Research Dossier RPC (Joins Graph, Cycles, Proof, Policy Clauses, Revisions & Community Signals)
CREATE OR REPLACE FUNCTION public.get_opportunity_dossier_v14(
    p_dedup_key TEXT,
    p_nationality TEXT DEFAULT 'EG',
    p_age INT DEFAULT NULL,
    p_degree TEXT DEFAULT NULL,
    p_gpa NUMERIC DEFAULT NULL
)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
SECURITY DEFINER
SET search_path = public
AS $$
DECLARE
    v_opp JSONB;
    v_org JSONB;
    v_ent JSONB;
    v_cycles JSONB;
    v_clauses JSONB;
    v_revisions JSONB;
    v_changelog JSONB;
    v_edges JSONB;
    v_comm JSONB;
    v_proof JSONB;
    v_domain TEXT;
    v_ent_id TEXT;
BEGIN
    SELECT to_jsonb(o.*) - 'search_tsv' - 'embedding_halfvec' - 'embedding_384' - 'embedding', o.funder_domain, o.id
    INTO v_opp, v_domain, v_ent_id
    FROM public.opportunities o
    WHERE o.dedup_key = p_dedup_key OR o.id = p_dedup_key
    LIMIT 1;

    SELECT to_jsonb(org.*) INTO v_org
    FROM public.organizations org
    WHERE org.domain = v_domain
    LIMIT 1;

    SELECT to_jsonb(pe.*) - 'embedding_halfvec' - 'embedding_384' - 'embedding'
    INTO v_ent
    FROM public.program_entities pe
    WHERE pe.entity_id = v_ent_id OR pe.slug = p_dedup_key
       OR (v_opp IS NOT NULL AND LOWER(pe.canonical_name) = LOWER(v_opp->>'opportunity_name'))
    LIMIT 1;

    IF v_ent IS NOT NULL THEN
        v_ent_id := v_ent->>'entity_id';
    END IF;

    SELECT COALESCE(jsonb_agg(to_jsonb(pc.*) ORDER BY pc.updated_at DESC), '[]'::JSONB)
    INTO v_cycles
    FROM public.program_cycles pc
    WHERE pc.entity_id = v_ent_id;

    SELECT COALESCE(jsonb_agg(
        jsonb_build_object(
            'chunk_id', pec.chunk_id,
            'section_label', pec.section_label,
            'doc_type', pec.doc_type,
            'source_url', pec.source_url,
            'chunk_text', pec.chunk_text
        ) ORDER BY pec.chunk_index ASC
    ), '[]'::JSONB)
    INTO v_clauses
    FROM (
        SELECT * FROM public.policy_evidence_chunks pec
        WHERE pec.dedup_key = p_dedup_key OR pec.entity_id = v_ent_id
        ORDER BY pec.chunk_index ASC
        LIMIT 12
    ) pec;

    SELECT COALESCE(jsonb_agg(to_jsonb(r.*) ORDER BY r.detected_at DESC), '[]'::JSONB)
    INTO v_revisions
    FROM (
        SELECT * FROM public.opportunity_revisions
        WHERE dedup_key = p_dedup_key
        ORDER BY detected_at DESC
        LIMIT 10
    ) r;

    SELECT COALESCE(jsonb_agg(to_jsonb(cl.*) ORDER BY cl.detected_at DESC), '[]'::JSONB)
    INTO v_changelog
    FROM (
        SELECT * FROM public.opportunity_change_log
        WHERE opportunity_key = p_dedup_key
        ORDER BY detected_at DESC
        LIMIT 10
    ) cl;

    SELECT COALESCE(jsonb_agg(to_jsonb(m.*) ORDER BY m.weight DESC), '[]'::JSONB)
    INTO v_edges
    FROM (
        SELECT * FROM public.master_graph_edges
        WHERE source_node IN (COALESCE(v_ent_id, ''), p_dedup_key, COALESCE('org_' || v_domain, ''))
           OR target_node IN (COALESCE(v_ent_id, ''), p_dedup_key)
        ORDER BY weight DESC
        LIMIT 16
    ) m;

    SELECT to_jsonb(cs.*) INTO v_comm
    FROM public.mv_community_outcome_stats cs
    WHERE cs.entity_id = v_ent_id
    LIMIT 1;

    v_proof := public.evaluate_eligibility_proof(p_dedup_key, p_nationality, p_age, p_degree, p_gpa, NULL, NULL);

    RETURN jsonb_build_object(
        'opportunity', v_opp,
        'organization', v_org,
        'program_entity', v_ent,
        'program_cycles', COALESCE(v_cycles, '[]'::JSONB),
        'eligibility_proof', v_proof,
        'policy_clauses', COALESCE(v_clauses, '[]'::JSONB),
        'revisions', COALESCE(v_revisions, '[]'::JSONB),
        'change_log', COALESCE(v_changelog, '[]'::JSONB),
        'graph_edges', COALESCE(v_edges, '[]'::JSONB),
        'community_stats', COALESCE(v_comm, '{}'::JSONB)
    );
END;
$$;

-- 8. v14 Architecture & Storage Telemetry (Snapshot-Backed <2ms Read, Zero Anon Timeout)
CREATE OR REPLACE FUNCTION public.refresh_v14_telemetry_snapshot()
RETURNS JSONB
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = public
AS $$
DECLARE
    v_base JSONB;
    v_384_opps BIGINT;
    v_384_ents BIGINT;
    v_chunks BIGINT;
    v_chunks_vec BIGINT;
    v_outcomes BIGINT;
    v_signals BIGINT;
    v_merged JSONB;
BEGIN
    v_base := public.refresh_v11_evolution_snapshot();
    SELECT COUNT(*) INTO v_384_opps FROM public.opportunities WHERE embedding_384 IS NOT NULL;
    SELECT COUNT(*) INTO v_384_ents FROM public.program_entities WHERE embedding_384 IS NOT NULL;
    SELECT COUNT(*), COUNT(*) FILTER (WHERE embedding_384 IS NOT NULL) INTO v_chunks, v_chunks_vec FROM public.policy_evidence_chunks;
    SELECT COUNT(*) INTO v_outcomes FROM public.community_outcomes;
    SELECT COUNT(*) INTO v_signals FROM public.verification_signals;

    v_merged := v_base || jsonb_build_object(
        'engine_version', 'v14.0-ss-deep-search-foundation',
        'pgvector_version', '0.8.2-halfvec384-bit384-iterative',
        'halfvec_384_opps_count', v_384_opps,
        'halfvec_384_entities_count', v_384_ents,
        'policy_chunks_count', v_chunks,
        'policy_chunks_vec384_count', v_chunks_vec,
        'community_outcomes_count', v_outcomes,
        'verification_signals_count', v_signals
    );

    UPDATE public.system_telemetry_snapshot
    SET payload = v_merged, updated_at = NOW()
    WHERE id = 1;

    RETURN v_merged;
END;
$$;

CREATE OR REPLACE FUNCTION public.get_v14_architecture_telemetry()
RETURNS JSONB
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = public
AS $$
    SELECT public.get_v11_evolution_telemetry();
$$;

SELECT public.refresh_v14_telemetry_snapshot();

GRANT EXECUTE ON FUNCTION public.evaluate_eligibility_proof TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.ss_deep_search_v14 TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.get_opportunity_dossier_v14 TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.get_v14_architecture_telemetry TO anon, authenticated;
