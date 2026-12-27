-- ============================================================================
-- SS Global Opportunities Wikipedia v20
-- Interactive Community Verification Gateway + 3-Horizon Pathway Planner ($0)
-- ============================================================================

CREATE INDEX IF NOT EXISTS idx_vs_entity_hash_time_v20
    ON public.verification_signals (entity_id, reporter_hash, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_co_entity_created_v20
    ON public.community_outcomes (entity_id, created_at DESC);

-- 1. Rate-limited Public Verification Signal RPC (called via Cloudflare Edge IP-hash gate)
CREATE OR REPLACE FUNCTION public.submit_v20_verification_signal(
    p_dedup_key TEXT,
    p_signal_type TEXT,
    p_reporter_hash TEXT,
    p_evidence_url TEXT DEFAULT NULL
)
RETURNS JSONB
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = public
AS $$
DECLARE
    v_dk TEXT := NULLIF(TRIM(COALESCE(p_dedup_key, '')), '');
    v_sig TEXT := LOWER(TRIM(COALESCE(p_signal_type, '')));
    v_rhash TEXT := NULLIF(TRIM(COALESCE(p_reporter_hash, '')), '');
    v_ent_id TEXT;
    v_recent INT := 0;
    v_legit INT := 0;
    v_dead INT := 0;
    v_scam INT := 0;
BEGIN
    IF v_dk IS NULL OR v_rhash IS NULL THEN
        RETURN jsonb_build_object('ok', false, 'error', 'missing_key_or_reporter');
    END IF;
    IF v_sig NOT IN ('verified_legit', 'link_dead', 'scam_report') THEN
        RETURN jsonb_build_object('ok', false, 'error', 'invalid_signal_type');
    END IF;

    SELECT COALESCE(
        (SELECT pe.entity_id
         FROM public.opportunities o
         JOIN public.program_entities pe ON (pe.entity_id = o.id OR LOWER(pe.canonical_name) = LOWER(o.opportunity_name))
         WHERE o.dedup_key = v_dk LIMIT 1),
        v_dk
    ) INTO v_ent_id;

    SELECT COUNT(*) INTO v_recent
    FROM public.verification_signals
    WHERE entity_id = v_ent_id
      AND signal_type = v_sig
      AND reporter_hash = v_rhash
      AND created_at >= NOW() - INTERVAL '24 hours';

    IF v_recent > 0 THEN
        SELECT
            COUNT(*) FILTER (WHERE signal_type = 'verified_legit')::INT,
            COUNT(*) FILTER (WHERE signal_type = 'link_dead')::INT,
            COUNT(*) FILTER (WHERE signal_type = 'scam_report')::INT
        INTO v_legit, v_dead, v_scam
        FROM public.verification_signals WHERE entity_id = v_ent_id;
        RETURN jsonb_build_object('ok', true, 'deduplicated', true, 'entity_id', v_ent_id, 'verified_legit', v_legit, 'link_dead', v_dead, 'scam_report', v_scam);
    END IF;

    INSERT INTO public.verification_signals (entity_id, signal_type, weight, reporter_hash, evidence_url)
    VALUES (v_ent_id, v_sig, 1.00, v_rhash, NULLIF(LEFT(TRIM(COALESCE(p_evidence_url, '')), 300), ''));

    SELECT
        COUNT(*) FILTER (WHERE signal_type = 'verified_legit')::INT,
        COUNT(*) FILTER (WHERE signal_type = 'link_dead')::INT,
        COUNT(*) FILTER (WHERE signal_type = 'scam_report')::INT
    INTO v_legit, v_dead, v_scam
    FROM public.verification_signals WHERE entity_id = v_ent_id;

    RETURN jsonb_build_object(
        'ok', true,
        'deduplicated', false,
        'entity_id', v_ent_id,
        'verified_legit', v_legit,
        'link_dead', v_dead,
        'scam_report', v_scam
    );
END;
$$;

-- 2. Community Outcome Submission RPC (awarded / shortlisted / applied / rejected)
CREATE OR REPLACE FUNCTION public.submit_v20_community_outcome(
    p_dedup_key TEXT,
    p_iso2 TEXT DEFAULT 'EG',
    p_outcome_status TEXT DEFAULT 'applied',
    p_gpa_band TEXT DEFAULT NULL,
    p_english_score TEXT DEFAULT NULL,
    p_notes TEXT DEFAULT NULL
)
RETURNS JSONB
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = public
AS $$
DECLARE
    v_dk TEXT := NULLIF(TRIM(COALESCE(p_dedup_key, '')), '');
    v_st TEXT := LOWER(TRIM(COALESCE(p_outcome_status, '')));
    v_iso TEXT := UPPER(COALESCE(NULLIF(TRIM(p_iso2), ''), 'EG'));
    v_ent_id TEXT;
    v_tot INT := 0;
    v_awarded INT := 0;
BEGIN
    IF v_dk IS NULL THEN
        RETURN jsonb_build_object('ok', false, 'error', 'missing_key');
    END IF;
    IF v_st NOT IN ('awarded', 'shortlisted', 'applied', 'rejected') THEN
        RETURN jsonb_build_object('ok', false, 'error', 'invalid_outcome_status');
    END IF;

    SELECT COALESCE(
        (SELECT pe.entity_id
         FROM public.opportunities o
         JOIN public.program_entities pe ON (pe.entity_id = o.id OR LOWER(pe.canonical_name) = LOWER(o.opportunity_name))
         WHERE o.dedup_key = v_dk LIMIT 1),
        v_dk
    ) INTO v_ent_id;

    INSERT INTO public.community_outcomes (entity_id, applicant_iso2, outcome_status, gpa_band, english_score, notes)
    VALUES (
        v_ent_id,
        LEFT(v_iso, 2),
        v_st,
        NULLIF(LEFT(TRIM(COALESCE(p_gpa_band, '')), 24), ''),
        NULLIF(LEFT(TRIM(COALESCE(p_english_score, '')), 24), ''),
        NULLIF(LEFT(TRIM(COALESCE(p_notes, '')), 240), '')
    );

    SELECT
        COUNT(*)::INT,
        COUNT(*) FILTER (WHERE outcome_status = 'awarded')::INT
    INTO v_tot, v_awarded
    FROM public.community_outcomes WHERE entity_id = v_ent_id;

    RETURN jsonb_build_object('ok', true, 'entity_id', v_ent_id, 'outcomes_total', v_tot, 'awarded_count', v_awarded);
END;
$$;

-- 3. Signal & Outcome Reader RPC
CREATE OR REPLACE FUNCTION public.get_v20_signal_summary(p_dedup_key TEXT)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
SECURITY DEFINER
SET search_path = public
AS $$
DECLARE
    v_ent_id TEXT;
BEGIN
    SELECT COALESCE(
        (SELECT pe.entity_id
         FROM public.opportunities o
         JOIN public.program_entities pe ON (pe.entity_id = o.id OR LOWER(pe.canonical_name) = LOWER(o.opportunity_name))
         WHERE o.dedup_key = p_dedup_key LIMIT 1),
        p_dedup_key
    ) INTO v_ent_id;

    RETURN jsonb_build_object(
        'entity_id', v_ent_id,
        'verified_legit', COALESCE((SELECT COUNT(*)::INT FROM public.verification_signals WHERE entity_id = v_ent_id AND signal_type = 'verified_legit'), 0),
        'link_dead', COALESCE((SELECT COUNT(*)::INT FROM public.verification_signals WHERE entity_id = v_ent_id AND signal_type = 'link_dead'), 0),
        'scam_report', COALESCE((SELECT COUNT(*)::INT FROM public.verification_signals WHERE entity_id = v_ent_id AND signal_type = 'scam_report'), 0),
        'outcomes_total', COALESCE((SELECT COUNT(*)::INT FROM public.community_outcomes WHERE entity_id = v_ent_id), 0),
        'awarded_count', COALESCE((SELECT COUNT(*)::INT FROM public.community_outcomes WHERE entity_id = v_ent_id AND outcome_status = 'awarded'), 0)
    );
END;
$$;

-- 4. 3-Horizon Personalized Opportunity Pathway Planner RPC
CREATE OR REPLACE FUNCTION public.build_v20_pathway_plan(
    p_nationality TEXT DEFAULT 'EG',
    p_age INT DEFAULT 22,
    p_degree TEXT DEFAULT 'undergraduate',
    p_gpa NUMERIC DEFAULT NULL,
    p_max_fee NUMERIC DEFAULT 0,
    p_no_ielts BOOLEAN DEFAULT TRUE,
    p_field_query TEXT DEFAULT 'nursing medical scholarship'
)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
SECURITY DEFINER
SET search_path = public
SET statement_timeout = '10s'
AS $$
DECLARE
    v_immediate JSONB;
    v_scholarships JSONB;
    v_upcoming JSONB;
    v_q TEXT := NULLIF(TRIM(COALESCE(p_field_query, '')), '');
BEGIN
    SELECT COALESCE(jsonb_agg(row_to_json(t)), '[]'::JSONB) INTO v_immediate
    FROM (
        SELECT
            o.dedup_key, o.opportunity_name, o.category_l1, o.country, o.iso2,
            o.fee_usd, o.deadline, o.official_url, o.trust_rank, o.egypt_eligible, o.ielts_req
        FROM public.opportunities o
        WHERE o.status <> 'expired'
          AND o.category_l1 IN ('courses_training', 'volunteering_humanitarian', 'hackathons_competitions')
          AND NOT COALESCE(o.restricted_domestic, FALSE)
          AND (p_max_fee IS NULL OR COALESCE(o.fee_usd, 0) <= p_max_fee)
          AND (NOT p_no_ielts OR LOWER(COALESCE(o.ielts_req, '')) NOT LIKE 'yes%')
          AND (UPPER(COALESCE(p_nationality, 'EG')) <> 'EG' OR LOWER(COALESCE(o.egypt_eligible, '')) = 'yes')
          AND (v_q IS NULL OR o.search_tsv @@ websearch_to_tsquery('english', v_q) OR o.opportunity_score >= 85)
        ORDER BY
            (CASE WHEN v_q IS NOT NULL AND o.search_tsv @@ websearch_to_tsquery('english', v_q) THEN 0 ELSE 1 END) ASC,
            COALESCE(o.trust_rank, 80) DESC,
            o.opportunity_score DESC
        LIMIT 6
    ) t;

    SELECT COALESCE(jsonb_agg(row_to_json(t)), '[]'::JSONB) INTO v_scholarships
    FROM (
        SELECT
            s.dedup_key, s.opportunity_name, s.category_l1, s.country, s.iso2,
            s.funding, s.fee_usd, s.deadline, s.official_url, s.trust_rank,
            s.egypt_eligible, s.ielts_req, s.eligibility_verdict
        FROM public.ss_deep_search_v14(
            COALESCE(v_q, 'scholarship'),
            NULL,
            NULL,
            NULL,
            (UPPER(COALESCE(p_nationality, 'EG')) = 'EG'),
            p_max_fee,
            p_no_ielts,
            COALESCE(p_nationality, 'EG'),
            p_age,
            p_degree,
            p_gpa,
            8,
            0
        ) s
        WHERE s.category_l1 IN ('scholarships', 'fellowships_exchanges')
          AND s.eligibility_verdict <> 'INELIGIBLE'
        LIMIT 6
    ) t;

    SELECT COALESCE(jsonb_agg(row_to_json(t)), '[]'::JSONB) INTO v_upcoming
    FROM (
        SELECT
            pe.entity_id AS dedup_key,
            pe.canonical_name AS opportunity_name,
            pe.category_l1,
            'Global' AS country,
            'XX' AS iso2,
            COALESCE(pe.typical_open_month, EXTRACT(MONTH FROM (NOW() + INTERVAL '45 days'))::INT) AS predicted_next_open_month,
            90 AS cycle_stability_score,
            pe.recurrence_pattern AS deadline,
            (SELECT pc.official_apply_url FROM public.program_cycles pc WHERE pc.entity_id = pe.entity_id AND pc.official_apply_url IS NOT NULL LIMIT 1) AS official_url,
            95 AS trust_rank
        FROM public.program_entities pe
        WHERE pe.category_l1 IN ('scholarships', 'fellowships_exchanges')
          AND pe.typical_open_month IS NOT NULL
        ORDER BY pe.verified_tier ASC, pe.typical_open_month ASC
        LIMIT 6
    ) t;

    RETURN jsonb_build_object(
        'engine', 'v20-pathway-planner',
        'profile', jsonb_build_object('nationality', p_nationality, 'age', p_age, 'degree', p_degree, 'max_fee', p_max_fee, 'no_ielts', p_no_ielts, 'field_query', p_field_query),
        'horizon_1_immediate_wins', v_immediate,
        'horizon_2_open_scholarships', v_scholarships,
        'horizon_3_prep_upcoming_cycles', v_upcoming
    );
END;
$$;

GRANT EXECUTE ON FUNCTION public.submit_v20_verification_signal TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.submit_v20_community_outcome TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.get_v20_signal_summary TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.build_v20_pathway_plan TO anon, authenticated;
