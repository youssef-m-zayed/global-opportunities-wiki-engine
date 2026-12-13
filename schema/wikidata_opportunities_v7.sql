-- ============================================================================
-- Global Opportunities Wikipedia v7 — Sovereign Knowledge Graph (Wikidata Model)
-- PostgreSQL 15+ / Supabase + pgvector
-- ============================================================================

CREATE EXTENSION IF NOT EXISTS vector;

-- 1. Canonical Organizations (Ministries, Universities, Foundations, IGOs)
CREATE TABLE IF NOT EXISTS organizations (
    org_id          TEXT PRIMARY KEY,
    canonical_name  TEXT NOT NULL,
    org_type        TEXT NOT NULL DEFAULT 'foundation', -- ministry | university | foundation | igo | research_lab | corporate
    domain          TEXT UNIQUE,
    country_iso2    CHAR(2) NOT NULL DEFAULT 'XX',
    openalex_id     TEXT,
    ror_id          TEXT,
    official_url    TEXT,
    trust_score     SMALLINT NOT NULL DEFAULT 85 CHECK (trust_score BETWEEN 0 AND 100),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_orgs_country_iso2 ON organizations (country_iso2);
CREATE INDEX IF NOT EXISTS idx_orgs_trust_score  ON organizations (trust_score DESC);

-- 2. Canonical Program Entities (Recurring Opportunity Concepts)
CREATE TABLE IF NOT EXISTS program_entities (
    entity_id            TEXT PRIMARY KEY,
    slug                 TEXT UNIQUE NOT NULL,
    org_id               TEXT NOT NULL REFERENCES organizations(org_id) ON DELETE RESTRICT,
    canonical_name       TEXT NOT NULL,
    aliases              TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    category_l1          TEXT NOT NULL,
    recurrence_pattern   TEXT NOT NULL DEFAULT 'annual', -- annual | biannual | rolling | one_off
    typical_open_month   SMALLINT CHECK (typical_open_month BETWEEN 1 AND 12),
    typical_close_month  SMALLINT CHECK (typical_close_month BETWEEN 1 AND 12),
    scam_risk_score      SMALLINT NOT NULL DEFAULT 0 CHECK (scam_risk_score BETWEEN 0 AND 100),
    verified_tier        SMALLINT NOT NULL DEFAULT 2 CHECK (verified_tier BETWEEN 1 AND 4),
    embedding            vector(768),
    search_tsv           TSVECTOR GENERATED ALWAYS AS (
        to_tsvector(
            'english',
            coalesce(canonical_name, '') || ' ' ||
            coalesce(slug, '') || ' ' ||
            coalesce(category_l1, '')
        )
    ) STORED,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_entities_org_id         ON program_entities (org_id);
CREATE INDEX IF NOT EXISTS idx_entities_category       ON program_entities (category_l1, verified_tier);
CREATE INDEX IF NOT EXISTS idx_entities_aliases_gin    ON program_entities USING GIN (aliases);
CREATE INDEX IF NOT EXISTS idx_entities_search_tsv     ON program_entities USING GIN (search_tsv);
CREATE INDEX IF NOT EXISTS idx_entities_embedding_hnsw ON program_entities USING hnsw (embedding vector_cosine_ops);

-- 3. Program Cycles (Annual / Cohort-Specific Instances)
CREATE TABLE IF NOT EXISTS program_cycles (
    cycle_id           TEXT PRIMARY KEY,
    entity_id          TEXT NOT NULL REFERENCES program_entities(entity_id) ON DELETE CASCADE,
    cycle_label        TEXT NOT NULL,
    open_date          DATE,
    deadline_iso       DATE,
    status             TEXT NOT NULL DEFAULT 'upcoming', -- upcoming | open | closing_7d | closing_30d | closed | rolling
    official_apply_url TEXT NOT NULL,
    content_sha256     CHAR(64),
    last_http_status   SMALLINT,
    last_checked_at    TIMESTAMPTZ,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (entity_id, cycle_label)
);

CREATE INDEX IF NOT EXISTS idx_cycles_entity_status ON program_cycles (entity_id, status);
CREATE INDEX IF NOT EXISTS idx_cycles_deadline_iso  ON program_cycles (deadline_iso) WHERE deadline_iso IS NOT NULL;

-- 4. Structured Eligibility & Financial Rules (1-to-1 per Cycle, with Provenance Quotes)
CREATE TABLE IF NOT EXISTS eligibility_rules (
    rule_id                   TEXT PRIMARY KEY,
    cycle_id                  TEXT UNIQUE NOT NULL REFERENCES program_cycles(cycle_id) ON DELETE CASCADE,
    eligible_iso2_allow       TEXT[] NOT NULL DEFAULT ARRAY['ALL']::TEXT[],
    eligible_iso2_deny        TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    min_age                   SMALLINT,
    max_age                   SMALLINT,
    allowed_current_degrees   TEXT[] NOT NULL DEFAULT ARRAY['open_any']::TEXT[],
    target_degrees            TEXT[] NOT NULL DEFAULT ARRAY['open_any']::TEXT[],
    min_gpa_percent           NUMERIC(5, 2),
    english_test_policy       TEXT NOT NULL DEFAULT 'varies', -- not_required | waived_for_english_medium | ielts_or_toefl_required | varies
    min_ielts_score           NUMERIC(3, 1),
    tuition_pct               SMALLINT CHECK (tuition_pct BETWEEN 0 AND 100),
    monthly_stipend_usd       INTEGER,
    flights_covered           BOOLEAN,
    housing_covered           BOOLEAN,
    visa_covered              BOOLEAN,
    health_insurance_covered  BOOLEAN,
    required_documents        TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    evidence_quotes           JSONB NOT NULL DEFAULT '[]'::JSONB,
    extraction_method         TEXT NOT NULL DEFAULT 'manual', -- manual | rule_parser | llm_verified | hybrid
    extraction_confidence     NUMERIC(3, 2) NOT NULL DEFAULT 0.80 CHECK (extraction_confidence BETWEEN 0 AND 1),
    updated_at                TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_rules_iso2_allow_gin   ON eligibility_rules USING GIN (eligible_iso2_allow);
CREATE INDEX IF NOT EXISTS idx_rules_iso2_deny_gin    ON eligibility_rules USING GIN (eligible_iso2_deny);
CREATE INDEX IF NOT EXISTS idx_rules_curr_deg_gin     ON eligibility_rules USING GIN (allowed_current_degrees);
CREATE INDEX IF NOT EXISTS idx_rules_target_deg_gin   ON eligibility_rules USING GIN (target_degrees);
CREATE INDEX IF NOT EXISTS idx_rules_docs_gin         ON eligibility_rules USING GIN (required_documents);
CREATE INDEX IF NOT EXISTS idx_rules_evidence_gin     ON eligibility_rules USING GIN (evidence_quotes);
CREATE INDEX IF NOT EXISTS idx_rules_english_policy   ON eligibility_rules (english_test_policy, tuition_pct);

-- 5. Wikidata-Style Provenance Revision Log
CREATE TABLE IF NOT EXISTS entity_revisions (
    revision_id     BIGSERIAL PRIMARY KEY,
    entity_id       TEXT NOT NULL REFERENCES program_entities(entity_id) ON DELETE CASCADE,
    actor_type      TEXT NOT NULL, -- system_monitor | extractor | moderator | community
    changed_fields  JSONB NOT NULL,
    source_url      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_revisions_entity_time ON entity_revisions (entity_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_revisions_fields_gin  ON entity_revisions USING GIN (changed_fields);

-- 6. Long-Tail University & Ministry Change-Detection Monitors
CREATE TABLE IF NOT EXISTS longtail_monitors (
    monitor_id            TEXT PRIMARY KEY,
    entity_id             TEXT NOT NULL REFERENCES program_entities(entity_id) ON DELETE CASCADE,
    target_url            TEXT UNIQUE NOT NULL,
    etag                  TEXT,
    last_modified         TEXT,
    last_content_sha256   CHAR(64),
    last_changed_at       TIMESTAMPTZ,
    check_interval_hours  SMALLINT NOT NULL DEFAULT 24
);

CREATE INDEX IF NOT EXISTS idx_monitors_entity_id ON longtail_monitors (entity_id);

-- 7. Anonymized Community Applicant Outcomes
CREATE TABLE IF NOT EXISTS community_outcomes (
    outcome_id            BIGSERIAL PRIMARY KEY,
    entity_id             TEXT NOT NULL REFERENCES program_entities(entity_id) ON DELETE CASCADE,
    cycle_id              TEXT REFERENCES program_cycles(cycle_id) ON DELETE SET NULL,
    applicant_iso2        CHAR(2) NOT NULL DEFAULT 'XX',
    outcome_status        TEXT NOT NULL, -- shortlisted | awarded | waitlisted | rejected
    gpa_band              TEXT,
    english_score         TEXT,
    funding_received_usd  INTEGER,
    notes                 TEXT,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_outcomes_entity_status ON community_outcomes (entity_id, outcome_status);

-- 8. Weighted Link / Scam / Accuracy Verification Signals
CREATE TABLE IF NOT EXISTS verification_signals (
    signal_id      BIGSERIAL PRIMARY KEY,
    entity_id      TEXT NOT NULL REFERENCES program_entities(entity_id) ON DELETE CASCADE,
    cycle_id       TEXT REFERENCES program_cycles(cycle_id) ON DELETE SET NULL,
    signal_type    TEXT NOT NULL, -- link_alive | link_dead | scam_report | verified_legit | deadline_corrected
    weight         NUMERIC(4, 2) NOT NULL DEFAULT 1.00,
    reporter_hash  TEXT,
    evidence_url   TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_signals_entity_type ON verification_signals (entity_id, signal_type, created_at DESC);
