-- ============================================================================
-- Global Opportunities Wikipedia v6 — Production PostgreSQL / Supabase Schema
-- Ready to execute in Supabase SQL Editor or any PostgreSQL 15+ database.
-- ============================================================================

CREATE TABLE IF NOT EXISTS funders (
    funder_domain      TEXT PRIMARY KEY,
    funder_name        TEXT NOT NULL,
    country_iso2       CHAR(2) DEFAULT 'XX',
    official_url       TEXT,
    grants_count       INTEGER DEFAULT 0,
    source_trust       SMALLINT DEFAULT 85,
    updated_at         TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS opportunities (
    dedup_key              TEXT PRIMARY KEY,
    simhash64              CHAR(16) NOT NULL,
    id                     TEXT NOT NULL,
    source_provider        TEXT NOT NULL,

    opportunity_name       TEXT NOT NULL,
    category_l1            TEXT NOT NULL,
    track                  TEXT NOT NULL,
    fields_of_study        TEXT[] NOT NULL DEFAULT ARRAY['all_fields'],
    apply_with             TEXT DEFAULT 'Official Portal',

    education_level        TEXT[] NOT NULL DEFAULT ARRAY['open_any'],
    eligible_nationalities TEXT[] NOT NULL DEFAULT ARRAY['VERIFY'],
    egypt_eligible         TEXT NOT NULL DEFAULT 'Verify',
    ielts_req              TEXT NOT NULL DEFAULT 'Varies',
    gpa_heavy              TEXT NOT NULL DEFAULT 'No',

    funding_type           TEXT NOT NULL DEFAULT 'varies',
    funding                TEXT DEFAULT 'Varies',
    fee_usd                NUMERIC(10, 2) NOT NULL DEFAULT 0.00,
    zero_barrier_flag      BOOLEAN NOT NULL DEFAULT FALSE,

    country                TEXT NOT NULL DEFAULT 'Global',
    iso2                   CHAR(2) NOT NULL DEFAULT 'XX',
    region                 TEXT NOT NULL DEFAULT 'Global',
    delivery_mode          TEXT NOT NULL DEFAULT 'in_person',

    deadline               TEXT DEFAULT 'Rolling',
    deadline_iso           DATE,
    days_to_deadline       INTEGER,
    status                 TEXT NOT NULL DEFAULT 'rolling',

    official_url           TEXT NOT NULL,
    funder_domain          TEXT,
    source_trust           SMALLINT NOT NULL DEFAULT 80,
    opportunity_score      SMALLINT NOT NULL DEFAULT 50,

    last_verified_utc      TIMESTAMPTZ DEFAULT NOW(),
    ingested_at            TIMESTAMPTZ DEFAULT NOW(),

    search_tsv             TSVECTOR GENERATED ALWAYS AS (
        to_tsvector('english', coalesce(opportunity_name, '') || ' ' || coalesce(country, '') || ' ' || coalesce(funding, '') || ' ' || coalesce(track, ''))
    ) STORED
);

-- High-speed multi-faceted filter & search indexes
CREATE INDEX IF NOT EXISTS idx_opp_category_status ON opportunities (category_l1, status, opportunity_score DESC);
CREATE INDEX IF NOT EXISTS idx_opp_egypt_zero      ON opportunities (egypt_eligible, zero_barrier_flag, opportunity_score DESC);
CREATE INDEX IF NOT EXISTS idx_opp_iso2            ON opportunities (iso2);
CREATE INDEX IF NOT EXISTS idx_opp_funding_type    ON opportunities (funding_type);
CREATE INDEX IF NOT EXISTS idx_opp_delivery_mode   ON opportunities (delivery_mode);
CREATE INDEX IF NOT EXISTS idx_opp_deadline_iso    ON opportunities (deadline_iso) WHERE deadline_iso IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_opp_fields_gin      ON opportunities USING GIN (fields_of_study);
CREATE INDEX IF NOT EXISTS idx_opp_edu_gin         ON opportunities USING GIN (education_level);
CREATE INDEX IF NOT EXISTS idx_opp_nat_gin         ON opportunities USING GIN (eligible_nationalities);
CREATE INDEX IF NOT EXISTS idx_opp_search_tsv      ON opportunities USING GIN (search_tsv);

-- Channel Auto-Publisher Deduplication Log (Telegram / WhatsApp / X / Discord / n8n)
CREATE TABLE IF NOT EXISTS channel_dispatch_log (
    id                 BIGSERIAL PRIMARY KEY,
    dedup_key          TEXT NOT NULL REFERENCES opportunities(dedup_key) ON DELETE CASCADE,
    channel_name       TEXT NOT NULL,
    external_post_id   TEXT,
    dispatched_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (dedup_key, channel_name)
);

-- User Saved & Tracked Opportunities (for future platform users)
CREATE TABLE IF NOT EXISTS user_saved_opportunities (
    user_id            UUID NOT NULL,
    dedup_key          TEXT NOT NULL REFERENCES opportunities(dedup_key) ON DELETE CASCADE,
    application_stage  TEXT NOT NULL DEFAULT 'saved',
    notes              TEXT,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (user_id, dedup_key)
);
