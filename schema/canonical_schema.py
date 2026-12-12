"""Canonical 30-Column Sovereign Schema for Global Opportunities Wikipedia (v6)."""

CANONICAL_COLUMNS = [
    # Identity & Dedup (4)
    "dedup_key",
    "simhash64",
    "id",
    "source_provider",
    # Core Content & Taxonomy (5)
    "opportunity_name",
    "category_l1",
    "track",
    "fields_of_study",
    "apply_with",
    # Eligibility & Audience (5)
    "education_level",
    "eligible_nationalities",
    "egypt_eligible",
    "ielts_req",
    "gpa_heavy",
    # Funding & Financials (4)
    "funding_type",
    "funding",
    "fee_usd",
    "zero_barrier_flag",
    # Geography & Delivery (4)
    "country",
    "iso2",
    "region",
    "delivery_mode",
    # Temporal Lifecycle (4)
    "deadline",
    "deadline_iso",
    "days_to_deadline",
    "status",
    # Graph, Provenance & Ranking (4)
    "official_url",
    "funder_domain",
    "source_trust",
    "opportunity_score",
    # Audit Timestamps (2)
    "last_verified_utc",
    "ingested_at",
]

CATEGORY_L1_ENUM = (
    "scholarships",
    "fellowships_exchanges",
    "grants_funding",
    "jobs_internships",
    "hackathons_competitions",
    "volunteering_humanitarian",
    "courses_training",
    "research_clinical",
    "funder_graph",
)

FUNDING_TYPE_ENUM = (
    "fully_funded",
    "partial_funded",
    "paid_salaried",
    "prize_cash",
    "research_grant",
    "free_program",
    "varies",
)

EDUCATION_LEVEL_ENUM = (
    "high_school",
    "undergraduate",
    "bachelor",
    "master",
    "phd",
    "postdoc",
    "professional",
    "open_any",
)

DELIVERY_MODE_ENUM = ("in_person", "remote_online", "hybrid")
STATUS_ENUM = ("closing_7d", "closing_30d", "open", "rolling", "expired")
