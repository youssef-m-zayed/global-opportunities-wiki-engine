-- Stage 4: Enable pgvector AI Semantic Matching & HNSW Index in Supabase
CREATE EXTENSION IF NOT EXISTS vector;

ALTER TABLE opportunities
  ADD COLUMN IF NOT EXISTS embedding vector(768);

CREATE INDEX IF NOT EXISTS idx_opp_embedding_hnsw
  ON opportunities USING hnsw (embedding vector_cosine_ops);

CREATE OR REPLACE FUNCTION match_opportunities(
  query_embedding vector(768),
  match_count int DEFAULT 20,
  only_egypt boolean DEFAULT false,
  only_zero_barrier boolean DEFAULT false
)
RETURNS TABLE (
  dedup_key text,
  opportunity_name text,
  category_l1 text,
  country text,
  funding_type text,
  deadline_iso date,
  official_url text,
  opportunity_score smallint,
  similarity float
)
LANGUAGE sql STABLE AS $$
  SELECT
    o.dedup_key, o.opportunity_name, o.category_l1, o.country,
    o.funding_type, o.deadline_iso, o.official_url, o.opportunity_score,
    1 - (o.embedding <=> query_embedding) AS similarity
  FROM opportunities o
  WHERE o.status <> 'expired'
    AND o.embedding IS NOT NULL
    AND (NOT only_egypt OR LOWER(o.egypt_eligible) = 'yes')
    AND (NOT only_zero_barrier OR o.zero_barrier_flag = TRUE)
  ORDER BY o.embedding <=> query_embedding
  LIMIT match_count;
$$;
